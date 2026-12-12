// KBoot Queue & Task Scheduler — Durable DB-backed job queue (atomic claim,
// exponential backoff, dead-letter queue, job batches/chains) + Cron scheduler.

namespace kboot_queue;

import std;
import json;
import kboot_ddd;
import kboot_orm;

// ---------------------------------------------------------------------------
// Compile-Time Job & Schedule Decorators
// ---------------------------------------------------------------------------

decorator Job(queue: const u8[:], max_retries: i64) on fn;
decorator Scheduled(cron: const u8[:], name: const u8[:]) on fn;

// ---------------------------------------------------------------------------
// Queue Schema Initialization
// ---------------------------------------------------------------------------

fn init_queue_tables(db: const kboot_orm::Db&) -> kboot_ddd::DomainError {
    return kboot_orm::db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_jobs (
            id TEXT PRIMARY KEY,
            queue TEXT NOT NULL DEFAULT 'default',
            job_name TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0,
            max_retries INTEGER NOT NULL DEFAULT 3,
            batch_id TEXT NOT NULL DEFAULT '',
            chain_next_id TEXT NOT NULL DEFAULT '',
            available_at_ms INTEGER NOT NULL,
            reserved_at_ms INTEGER NOT NULL DEFAULT 0,
            completed_at_ms INTEGER NOT NULL DEFAULT 0,
            last_error TEXT NOT NULL DEFAULT '',
            created_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_kboot_jobs_claim ON _kboot_jobs(queue, status, available_at_ms);

        CREATE TABLE IF NOT EXISTS _kboot_job_batches (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            total_jobs INTEGER NOT NULL DEFAULT 0,
            completed_jobs INTEGER NOT NULL DEFAULT 0,
            failed_jobs INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'running',
            created_at_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS _kboot_schedules (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            cron_expr TEXT NOT NULL,
            interval_ms INTEGER NOT NULL DEFAULT 0,
            next_run_ms INTEGER NOT NULL,
            last_run_ms INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'active'
        );
        """);
}

// ---------------------------------------------------------------------------
// Enqueue, Batching, Atomic Claim, Complete, Retry/Backoff & Dead-Letter
// ---------------------------------------------------------------------------

struct ClaimedJob {
    id: u8[..63] = "",
    queue: u8[..63] = "default",
    job_name: u8[..127] = "",
    attempts: i64 = 0,
    max_retries: i64 = 3,
    batch_id: u8[..63] = "",
    chain_next_id: u8[..63] = "",
}

fn enqueue(db: const kboot_orm::Db&, queue: const u8[:], job_name: const u8[:],
           payload_json: const u8[:], delay_ms: i64, max_retries: i64,
           batch_id: const u8[:], id_out: u8[>..]&) -> kboot_ddd::DomainError {
    let jid = kboot_ddd::entity_id_new("job");
    let now = kboot_ddd::now_ms();
    let avail = now + (if delay_ms > 0 { delay_ms } else { 0 });
    let stmt, err = kboot_orm::db_prepare(db, """
        INSERT INTO _kboot_jobs
            (id, queue, job_name, payload_json, status, attempts, max_retries, batch_id, available_at_ms, created_at_ms)
        VALUES (?, ?, ?, ?, 'pending', 0, ?, ?, ?, ?)
        """);
    if kboot_ddd::is_err(err) { return err; }
    defer kboot_orm::sqlite_finalize(stmt);
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, jid.raw[..]);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, queue);
    let _ = kboot_orm::sqlite_bind_text(stmt, 3, job_name);
    let _ = kboot_orm::sqlite_bind_text(stmt, 4, payload_json);
    let _ = kboot_orm::sqlite_bind_int(stmt, 5, max_retries);
    let _ = kboot_orm::sqlite_bind_text(stmt, 6, batch_id);
    let _ = kboot_orm::sqlite_bind_int(stmt, 7, avail);
    let _ = kboot_orm::sqlite_bind_int(stmt, 8, now);
    if kboot_orm::sqlite_step(stmt) != kboot_orm::SQLITE_DONE {
        return kboot_ddd::err_infra("job_enqueue_failed", "failed to insert job");
    }
    id_out.append(jid.raw[..]);
    return kboot_ddd::ok_err();
}

// Create a job batch record for fan-out tracking.
fn batch_create(db: const kboot_orm::Db&, name: const u8[:], total_jobs: i64, id_out: u8[>..]&) -> kboot_ddd::DomainError {
    let bid = kboot_ddd::entity_id_new("bat");
    let stmt, err = kboot_orm::db_prepare(db,
        "INSERT INTO _kboot_job_batches (id, name, total_jobs, created_at_ms) VALUES (?, ?, ?, ?)");
    if kboot_ddd::is_err(err) { return err; }
    defer kboot_orm::sqlite_finalize(stmt);
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, bid.raw[..]);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, name);
    let _ = kboot_orm::sqlite_bind_int(stmt, 3, total_jobs);
    let _ = kboot_orm::sqlite_bind_int(stmt, 4, kboot_ddd::now_ms());
    if kboot_orm::sqlite_step(stmt) != kboot_orm::SQLITE_DONE {
        return kboot_ddd::err_infra("batch_create_failed", "failed to create batch");
    }
    id_out.append(bid.raw[..]);
    return kboot_ddd::ok_err();
}

// Atomically claim the next ready job in `queue`. Returns true if a job was claimed.
fn claim_next(db: const kboot_orm::Db&, queue: const u8[:], now_ms: i64,
              job_out: ClaimedJob&, payload_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }

    let sel, es = kboot_orm::db_prepare(db, """
        SELECT id, queue, job_name, payload_json, attempts, max_retries, batch_id, chain_next_id
        FROM _kboot_jobs
        WHERE queue = ? AND status = 'pending' AND available_at_ms <= ?
        ORDER BY available_at_ms ASC, created_at_ms ASC
        LIMIT 1
        """);
    if kboot_ddd::is_err(es) {
        let _ = kboot_orm::db_rollback(db);
        return false, es;
    }
    let _ = kboot_orm::sqlite_bind_text(sel, 1, queue);
    let _ = kboot_orm::sqlite_bind_int(sel, 2, now_ms);
    let rc = kboot_orm::sqlite_step(sel);
    if rc != kboot_orm::SQLITE_ROW {
        kboot_orm::sqlite_finalize(sel);
        let _ = kboot_orm::db_rollback(db);
        return false, kboot_ddd::ok_err();
    }

    var id_s: u8[>..] = []; kboot_orm::stmt_text(sel, 0, id_s);
    var q_s: u8[>..] = []; kboot_orm::stmt_text(sel, 1, q_s);
    var nm_s: u8[>..] = []; kboot_orm::stmt_text(sel, 2, nm_s);
    payload_out.clear(); kboot_orm::stmt_text(sel, 3, payload_out);
    let attempts = kboot_orm::sqlite_col_int(sel, 4) + 1;
    let max_ret = kboot_orm::sqlite_col_int(sel, 5);
    var bat_s: u8[>..] = []; kboot_orm::stmt_text(sel, 6, bat_s);
    var chn_s: u8[>..] = []; kboot_orm::stmt_text(sel, 7, chn_s);
    kboot_orm::sqlite_finalize(sel);

    let upd, eu = kboot_orm::db_prepare(db,
        "UPDATE _kboot_jobs SET status = 'running', attempts = ?, reserved_at_ms = ? WHERE id = ? AND status = 'pending'");
    if kboot_ddd::is_err(eu) {
        let _ = kboot_orm::db_rollback(db);
        return false, eu;
    }
    let _ = kboot_orm::sqlite_bind_int(upd, 1, attempts);
    let _ = kboot_orm::sqlite_bind_int(upd, 2, now_ms);
    let _ = kboot_orm::sqlite_bind_text(upd, 3, id_s[..]);
    let _ = kboot_orm::sqlite_step(upd);
    kboot_orm::sqlite_finalize(upd);

    let changed = kboot_orm::sqlite_changes(db.handle);
    let ec = kboot_orm::db_commit(db);
    if kboot_ddd::is_err(ec) || changed == 0 {
        return false, ec;
    }

    job_out = ClaimedJob {
        id: kboot_ddd::clip(id_s[..], 63),
        queue: kboot_ddd::clip(q_s[..], 63),
        job_name: kboot_ddd::clip(nm_s[..], 127),
        attempts: attempts,
        max_retries: max_ret,
        batch_id: kboot_ddd::clip(bat_s[..], 63),
        chain_next_id: kboot_ddd::clip(chn_s[..], 63),
    };
    return true, kboot_ddd::ok_err();
}

fn job_complete(db: const kboot_orm::Db&, job: ClaimedJob) -> kboot_ddd::DomainError {
    let stmt, err = kboot_orm::db_prepare(db,
        "UPDATE _kboot_jobs SET status = 'completed', completed_at_ms = ? WHERE id = ?");
    if kboot_ddd::is_err(err) { return err; }
    let _ = kboot_orm::sqlite_bind_int(stmt, 1, kboot_ddd::now_ms());
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, job.id[..]);
    let _ = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);

    if job.batch_id.len > 0 {
        let bstmt, be = kboot_orm::db_prepare(db, """
            UPDATE _kboot_job_batches
            SET completed_jobs = completed_jobs + 1,
                status = CASE WHEN completed_jobs + 1 + failed_jobs >= total_jobs THEN 'finished' ELSE status END
            WHERE id = ?
            """);
        if !kboot_ddd::is_err(be) {
            let _ = kboot_orm::sqlite_bind_text(bstmt, 1, job.batch_id[..]);
            let _ = kboot_orm::sqlite_step(bstmt);
            kboot_orm::sqlite_finalize(bstmt);
        }
    }
    return kboot_ddd::ok_err();
}

// Fail a job: schedules exponential backoff retry if attempts < max_retries, otherwise moves to dead-letter ('failed').
fn job_fail(db: const kboot_orm::Db&, job: ClaimedJob, reason: const u8[:], base_backoff_ms: i64) -> bool, kboot_ddd::DomainError {
    let dead = job.attempts >= job.max_retries;
    let next_status = if dead { "failed" } else { "pending" };
    let shift = clamp(job.attempts - 1, 0, 10);
    let delay = base_backoff_ms * (1 << shift);
    let next_avail = kboot_ddd::now_ms() + delay;

    let stmt, err = kboot_orm::db_prepare(db,
        "UPDATE _kboot_jobs SET status = ?, available_at_ms = ?, last_error = ? WHERE id = ?");
    if kboot_ddd::is_err(err) { return dead, err; }
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, next_status);
    let _ = kboot_orm::sqlite_bind_int(stmt, 2, next_avail);
    let _ = kboot_orm::sqlite_bind_text(stmt, 3, reason);
    let _ = kboot_orm::sqlite_bind_text(stmt, 4, job.id[..]);
    let _ = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);

    if dead && job.batch_id.len > 0 {
        let bstmt, be = kboot_orm::db_prepare(db,
            "UPDATE _kboot_job_batches SET failed_jobs = failed_jobs + 1 WHERE id = ?");
        if !kboot_ddd::is_err(be) {
            let _ = kboot_orm::sqlite_bind_text(bstmt, 1, job.batch_id[..]);
            let _ = kboot_orm::sqlite_step(bstmt);
            kboot_orm::sqlite_finalize(bstmt);
        }
    }
    return dead, kboot_ddd::ok_err();
}

// ---------------------------------------------------------------------------
// Cron Expression Matcher (5-field standard cron: min hour dom month dow)
// Supports *, */step, exact value, comma lists (1,15,30), and ranges (1-5).
// ---------------------------------------------------------------------------

fn cron_field_matches(expr: const u8[:], val: i64) -> bool {
    let e = trim(expr);
    if e == "*" { return true; }
    var pos: i64 = 0;
    while pos <= e.len {
        let comma = find(e[pos..], ",");
        let end = if comma < 0 { e.len } else { pos + comma };
        let part = trim(e[pos..end]);
        if starts_with(part, "*/") {
            let step, ok = parse_int(part[2..], 10);
            if ok && step > 0 && (val % step) == 0 { return true; }
        } else {
            let dash = find(part, "-");
            if dash > 0 {
                let lo, ok1 = parse_int(part[..dash], 10);
                let hi, ok2 = parse_int(part[dash + 1..], 10);
                if ok1 && ok2 && val >= lo && val <= hi { return true; }
            } else {
                let exact, ok = parse_int(part, 10);
                if ok && val == exact { return true; }
            }
        }
        if comma < 0 { break; }
        pos = end + 1;
    }
    return false;
}

fn cron_matches(expr: const u8[:], minute: i64, hour: i64, dom: i64, month: i64, dow: i64) -> bool {
    let vals: i64[5] = [minute, hour, dom, month, dow];
    var pos: i64 = 0;
    var field_idx: i64 = 0;
    while pos < expr.len && field_idx < 5 {
        while pos < expr.len && expr[pos] == ' ' { pos += 1; }
        if pos >= expr.len { break; }
        var end = pos;
        while end < expr.len && expr[end] != ' ' { end += 1; }
        if !cron_field_matches(expr[pos..end], vals[field_idx]) { return false; }
        field_idx += 1;
        pos = end;
    }
    return field_idx == 5;
}

// Atomic schedule claim for multi-replica safe recurring tasks (mirrors KSpace routine claim!).
fn schedule_register(db: const kboot_orm::Db&, name: const u8[:], cron_expr: const u8[:],
                     interval_ms: i64, first_run_ms: i64) -> kboot_ddd::DomainError {
    let sid = kboot_ddd::entity_id_new("sch");
    let stmt, err = kboot_orm::db_prepare(db, """
        INSERT OR IGNORE INTO _kboot_schedules (id, name, cron_expr, interval_ms, next_run_ms, status)
        VALUES (?, ?, ?, ?, ?, 'active')
        """);
    if kboot_ddd::is_err(err) { return err; }
    defer kboot_orm::sqlite_finalize(stmt);
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, sid.raw[..]);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, name);
    let _ = kboot_orm::sqlite_bind_text(stmt, 3, cron_expr);
    let _ = kboot_orm::sqlite_bind_int(stmt, 4, interval_ms);
    let _ = kboot_orm::sqlite_bind_int(stmt, 5, first_run_ms);
    let _ = kboot_orm::sqlite_step(stmt);
    return kboot_ddd::ok_err();
}

// Atomically claim a due schedule by advancing next_run_ms only while still due.
fn schedule_claim_due(db: const kboot_orm::Db&, name: const u8[:], now_ms: i64, next_run_ms: i64) -> bool {
    let stmt, err = kboot_orm::db_prepare(db, """
        UPDATE _kboot_schedules
        SET next_run_ms = ?, last_run_ms = ?
        WHERE name = ? AND status = 'active' AND next_run_ms <= ?
        """);
    if kboot_ddd::is_err(err) { return false; }
    let _ = kboot_orm::sqlite_bind_int(stmt, 1, next_run_ms);
    let _ = kboot_orm::sqlite_bind_int(stmt, 2, now_ms);
    let _ = kboot_orm::sqlite_bind_text(stmt, 3, name);
    let _ = kboot_orm::sqlite_bind_int(stmt, 4, now_ms);
    let _ = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    return kboot_orm::sqlite_changes(db.handle) > 0;
}
