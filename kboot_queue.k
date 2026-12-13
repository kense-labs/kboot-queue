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
            lease_epoch INTEGER NOT NULL DEFAULT 0,
            lease_expires_at_ms INTEGER NOT NULL DEFAULT 0,
            batch_id TEXT NOT NULL DEFAULT '',
            chain_next_id TEXT NOT NULL DEFAULT '',
            idempotency_key TEXT NOT NULL DEFAULT '',
            available_at_ms INTEGER NOT NULL,
            reserved_at_ms INTEGER NOT NULL DEFAULT 0,
            completed_at_ms INTEGER NOT NULL DEFAULT 0,
            last_error TEXT NOT NULL DEFAULT '',
            created_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_kboot_jobs_claim ON _kboot_jobs(queue, status, available_at_ms);
        CREATE INDEX IF NOT EXISTS idx_kboot_jobs_lease ON _kboot_jobs(queue, status, lease_expires_at_ms);
        CREATE UNIQUE INDEX IF NOT EXISTS idx_kboot_jobs_idem ON _kboot_jobs(queue, idempotency_key) WHERE idempotency_key != '';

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
    lease_epoch: i64 = 0,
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

// Idempotent job enqueue: if a job with the same (queue, idempotency_key) already exists,
// returns created=false with the existing job ID instead of inserting a duplicate.
fn enqueue_unique(db: const kboot_orm::Db&, queue: const u8[:], job_name: const u8[:],
                  payload_json: const u8[:], idempotency_key: const u8[:], delay_ms: i64,
                  max_retries: i64, batch_id: const u8[:], id_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    if idempotency_key.len == 0 {
        let e = enqueue(db, queue, job_name, payload_json, delay_ms, max_retries, batch_id, id_out);
        return !kboot_ddd::is_err(e), e;
    }
    let jid = kboot_ddd::entity_id_new("job");
    let now = kboot_ddd::now_ms();
    let avail = now + (if delay_ms > 0 { delay_ms } else { 0 });
    let stmt, err = kboot_orm::db_prepare(db, """
        INSERT OR IGNORE INTO _kboot_jobs
            (id, queue, job_name, payload_json, status, attempts, max_retries, batch_id, idempotency_key, available_at_ms, created_at_ms)
        VALUES (?, ?, ?, ?, 'pending', 0, ?, ?, ?, ?, ?)
        """);
    if kboot_ddd::is_err(err) { return false, err; }
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, jid.raw[..]);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, queue);
    let _ = kboot_orm::sqlite_bind_text(stmt, 3, job_name);
    let _ = kboot_orm::sqlite_bind_text(stmt, 4, payload_json);
    let _ = kboot_orm::sqlite_bind_int(stmt, 5, max_retries);
    let _ = kboot_orm::sqlite_bind_text(stmt, 6, batch_id);
    let _ = kboot_orm::sqlite_bind_text(stmt, 7, idempotency_key);
    let _ = kboot_orm::sqlite_bind_int(stmt, 8, avail);
    let _ = kboot_orm::sqlite_bind_int(stmt, 9, now);
    let _ = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);

    if kboot_orm::sqlite_changes(db.handle) > 0 {
        id_out.append(jid.raw[..]);
        return true, kboot_ddd::ok_err();
    }
    let sel, es = kboot_orm::db_prepare(db,
        "SELECT id FROM _kboot_jobs WHERE queue = ? AND idempotency_key = ? LIMIT 1");
    if kboot_ddd::is_err(es) { return false, es; }
    defer kboot_orm::sqlite_finalize(sel);
    let _ = kboot_orm::sqlite_bind_text(sel, 1, queue);
    let _ = kboot_orm::sqlite_bind_text(sel, 2, idempotency_key);
    if kboot_orm::sqlite_step(sel) == kboot_orm::SQLITE_ROW {
        kboot_orm::stmt_text(sel, 0, id_out);
    }
    return false, kboot_ddd::ok_err();
}

// Append a chained dependent job that stays in 'waiting_chain' until `parent_job_id` completes.
fn enqueue_chain_next(db: const kboot_orm::Db&, parent_job_id: const u8[:], queue: const u8[:],
                      job_name: const u8[:], payload_json: const u8[:], max_retries: i64,
                      child_id_out: u8[>..]&) -> kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return eb; }
    let cid = kboot_ddd::entity_id_new("job");
    let now = kboot_ddd::now_ms();
    let ins, ei = kboot_orm::db_prepare(db, """
        INSERT INTO _kboot_jobs
            (id, queue, job_name, payload_json, status, attempts, max_retries, available_at_ms, created_at_ms)
        VALUES (?, ?, ?, ?, 'waiting_chain', 0, ?, ?, ?)
        """);
    if kboot_ddd::is_err(ei) { let _ = kboot_orm::db_rollback(db); return ei; }
    let _ = kboot_orm::sqlite_bind_text(ins, 1, cid.raw[..]);
    let _ = kboot_orm::sqlite_bind_text(ins, 2, queue);
    let _ = kboot_orm::sqlite_bind_text(ins, 3, job_name);
    let _ = kboot_orm::sqlite_bind_text(ins, 4, payload_json);
    let _ = kboot_orm::sqlite_bind_int(ins, 5, max_retries);
    let _ = kboot_orm::sqlite_bind_int(ins, 6, now);
    let _ = kboot_orm::sqlite_bind_int(ins, 7, now);
    let rci = kboot_orm::sqlite_step(ins);
    kboot_orm::sqlite_finalize(ins);
    if rci != kboot_orm::SQLITE_DONE {
        let _ = kboot_orm::db_rollback(db);
        return kboot_ddd::err_infra("chain_insert_failed", "failed creating chained job");
    }

    let lnk, el = kboot_orm::db_prepare(db,
        "UPDATE _kboot_jobs SET chain_next_id = ? WHERE id = ? AND status IN ('pending', 'running', 'waiting_chain')");
    if kboot_ddd::is_err(el) { let _ = kboot_orm::db_rollback(db); return el; }
    let _ = kboot_orm::sqlite_bind_text(lnk, 1, cid.raw[..]);
    let _ = kboot_orm::sqlite_bind_text(lnk, 2, parent_job_id);
    let _ = kboot_orm::sqlite_step(lnk);
    kboot_orm::sqlite_finalize(lnk);
    if kboot_orm::sqlite_changes(db.handle) == 0 {
        let _ = kboot_orm::db_rollback(db);
        return kboot_ddd::err_conflict("chain_parent_invalid", "parent job not found or already terminal");
    }
    let ec = kboot_orm::db_commit(db);
    if kboot_ddd::is_err(ec) { return ec; }
    child_id_out.append(cid.raw[..]);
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

// Reclaim running jobs whose worker lease has expired (crash recovery).
// Jobs that already exhausted max_retries move atomically to dead-letter ('failed')
// and update their batch counters; remaining jobs return to 'pending' for retry.
fn reclaim_expired_leases(db: const kboot_orm::Db&, queue: const u8[:], now_ms: i64) -> i64, kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return 0, eb; }

    // 1. Dead-letter expired jobs that have exhausted attempts, updating batch counters atomically
    let sel_dead, ed = kboot_orm::db_prepare(db, """
        SELECT id, batch_id FROM _kboot_jobs
        WHERE queue = ? AND status = 'running' AND lease_expires_at_ms > 0
          AND lease_expires_at_ms <= ? AND attempts >= max_retries
        """);
    if kboot_ddd::is_err(ed) {
        let _ = kboot_orm::db_rollback(db);
        return 0, ed;
    }
    let _ = kboot_orm::sqlite_bind_text(sel_dead, 1, queue);
    let _ = kboot_orm::sqlite_bind_int(sel_dead, 2, now_ms);
    var dead_ids: u8[..63][>..<] = [];
    var dead_bats: u8[..63][>..<] = [];
    while kboot_orm::sqlite_step(sel_dead) == kboot_orm::SQLITE_ROW {
        var jid: u8[>..] = []; kboot_orm::stmt_text(sel_dead, 0, jid);
        var bid: u8[>..] = []; kboot_orm::stmt_text(sel_dead, 1, bid);
        dead_ids.push(kboot_ddd::clip(jid[..], 63));
        dead_bats.push(kboot_ddd::clip(bid[..], 63));
    }
    kboot_orm::sqlite_finalize(sel_dead);

    var reclaimed: i64 = 0;
    for i in dead_ids.len {
        let udead, eud = kboot_orm::db_prepare(db, """
            UPDATE _kboot_jobs
            SET status = 'failed', lease_expires_at_ms = 0, last_error = 'lease_expired_max_retries'
            WHERE id = ? AND status = 'running'
            """);
        if !kboot_ddd::is_err(eud) {
            let _ = kboot_orm::sqlite_bind_text(udead, 1, dead_ids[i][..]);
            let _ = kboot_orm::sqlite_step(udead);
            kboot_orm::sqlite_finalize(udead);
            if kboot_orm::sqlite_changes(db.handle) > 0 {
                reclaimed += 1;
                if dead_bats[i].len > 0 {
                    let bstmt, be = kboot_orm::db_prepare(db, """
                        UPDATE _kboot_job_batches
                        SET failed_jobs = failed_jobs + 1,
                            status = CASE WHEN completed_jobs + failed_jobs + 1 >= total_jobs THEN 'finished' ELSE status END
                        WHERE id = ?
                        """);
                    if !kboot_ddd::is_err(be) {
                        let _ = kboot_orm::sqlite_bind_text(bstmt, 1, dead_bats[i][..]);
                        let _ = kboot_orm::sqlite_step(bstmt);
                        kboot_orm::sqlite_finalize(bstmt);
                    }
                }
            }
        }
    }

    // 2. Return retryable expired jobs to 'pending' so another worker can claim them
    let upd, eu = kboot_orm::db_prepare(db, """
        UPDATE _kboot_jobs
        SET status = 'pending', lease_expires_at_ms = 0, available_at_ms = ?
        WHERE queue = ? AND status = 'running' AND lease_expires_at_ms > 0
          AND lease_expires_at_ms <= ? AND attempts < max_retries
        """);
    if kboot_ddd::is_err(eu) {
        let _ = kboot_orm::db_rollback(db);
        return 0, eu;
    }
    let _ = kboot_orm::sqlite_bind_int(upd, 1, now_ms);
    let _ = kboot_orm::sqlite_bind_text(upd, 2, queue);
    let _ = kboot_orm::sqlite_bind_int(upd, 3, now_ms);
    let _ = kboot_orm::sqlite_step(upd);
    kboot_orm::sqlite_finalize(upd);
    reclaimed += kboot_orm::sqlite_changes(db.handle);

    let ec = kboot_orm::db_commit(db);
    if kboot_ddd::is_err(ec) { return 0, ec; }
    return reclaimed, kboot_ddd::ok_err();
}

// Atomically claim the next ready job in `queue` with a monotonic lease_epoch fence.
fn claim_next_with_lease(db: const kboot_orm::Db&, queue: const u8[:], now_ms: i64, lease_ms: i64,
                         job_out: ClaimedJob&, payload_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }

    let sel, es = kboot_orm::db_prepare(db, """
        SELECT id, queue, job_name, payload_json, attempts, max_retries, lease_epoch, batch_id, chain_next_id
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
    let cur_epoch = kboot_orm::sqlite_col_int(sel, 6);
    let next_epoch = cur_epoch + 1;
    var bat_s: u8[>..] = []; kboot_orm::stmt_text(sel, 7, bat_s);
    var chn_s: u8[>..] = []; kboot_orm::stmt_text(sel, 8, chn_s);
    kboot_orm::sqlite_finalize(sel);

    let effective_lease = if lease_ms > 0 { lease_ms } else { 30000 };
    let upd, eu = kboot_orm::db_prepare(db, """
        UPDATE _kboot_jobs
        SET status = 'running', attempts = ?, lease_epoch = ?, reserved_at_ms = ?, lease_expires_at_ms = ?
        WHERE id = ? AND status = 'pending' AND lease_epoch = ?
        """);
    if kboot_ddd::is_err(eu) {
        let _ = kboot_orm::db_rollback(db);
        return false, eu;
    }
    let _ = kboot_orm::sqlite_bind_int(upd, 1, attempts);
    let _ = kboot_orm::sqlite_bind_int(upd, 2, next_epoch);
    let _ = kboot_orm::sqlite_bind_int(upd, 3, now_ms);
    let _ = kboot_orm::sqlite_bind_int(upd, 4, now_ms + effective_lease);
    let _ = kboot_orm::sqlite_bind_text(upd, 5, id_s[..]);
    let _ = kboot_orm::sqlite_bind_int(upd, 6, cur_epoch);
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
        lease_epoch: next_epoch,
        batch_id: kboot_ddd::clip(bat_s[..], 63),
        chain_next_id: kboot_ddd::clip(chn_s[..], 63),
    };
    return true, kboot_ddd::ok_err();
}

// Atomically claim the next ready job in `queue` with default 30s lease.
fn claim_next(db: const kboot_orm::Db&, queue: const u8[:], now_ms: i64,
              job_out: ClaimedJob&, payload_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    return claim_next_with_lease(db, queue, now_ms, 30000, job_out, payload_out);
}

// Atomically complete a claimed job ONLY while caller owns (status='running', lease_epoch).
// Updates batch completion counters inside the same transaction so stale workers never double-count.
fn job_complete(db: const kboot_orm::Db&, job: ClaimedJob) -> kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return eb; }

    let stmt, err = kboot_orm::db_prepare(db, """
        UPDATE _kboot_jobs
        SET status = 'completed', completed_at_ms = ?, lease_expires_at_ms = 0
        WHERE id = ? AND status = 'running' AND lease_epoch = ?
        """);
    if kboot_ddd::is_err(err) {
        let _ = kboot_orm::db_rollback(db);
        return err;
    }
    let _ = kboot_orm::sqlite_bind_int(stmt, 1, kboot_ddd::now_ms());
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, job.id[..]);
    let _ = kboot_orm::sqlite_bind_int(stmt, 3, job.lease_epoch);
    let _ = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);

    if kboot_orm::sqlite_changes(db.handle) == 0 {
        let _ = kboot_orm::db_rollback(db);
        return kboot_ddd::err_concurrency("stale job lease: job is no longer owned by this worker");
    }

    if job.batch_id.len > 0 {
        let bstmt, be = kboot_orm::db_prepare(db, """
            UPDATE _kboot_job_batches
            SET completed_jobs = completed_jobs + 1,
                status = CASE WHEN completed_jobs + 1 + failed_jobs >= total_jobs THEN 'finished' ELSE status END
            WHERE id = ?
            """);
        if kboot_ddd::is_err(be) {
            let _ = kboot_orm::db_rollback(db);
            return be;
        }
        let _ = kboot_orm::sqlite_bind_text(bstmt, 1, job.batch_id[..]);
        let _ = kboot_orm::sqlite_step(bstmt);
        kboot_orm::sqlite_finalize(bstmt);
    }
    if job.chain_next_id.len > 0 {
        let cstmt, ce = kboot_orm::db_prepare(db, """
            UPDATE _kboot_jobs
            SET status = 'pending', available_at_ms = ?
            WHERE id = ? AND status = 'waiting_chain'
            """);
        if kboot_ddd::is_err(ce) {
            let _ = kboot_orm::db_rollback(db);
            return ce;
        }
        let _ = kboot_orm::sqlite_bind_int(cstmt, 1, kboot_ddd::now_ms());
        let _ = kboot_orm::sqlite_bind_text(cstmt, 2, job.chain_next_id[..]);
        let _ = kboot_orm::sqlite_step(cstmt);
        kboot_orm::sqlite_finalize(cstmt);
    }
    return kboot_orm::db_commit(db);
}

// Fail a job (fenced by lease_epoch): schedules exponential backoff retry if attempts < max_retries,
// otherwise moves atomically to dead-letter ('failed') and updates batch completion status.
fn job_fail(db: const kboot_orm::Db&, job: ClaimedJob, reason: const u8[:], base_backoff_ms: i64) -> bool, kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }

    let dead = job.attempts >= job.max_retries;
    let next_status = if dead { "failed" } else { "pending" };
    let shift = clamp(job.attempts - 1, 0, 10);
    let delay = base_backoff_ms * (1 << shift);
    let next_avail = if dead { 0 } else { kboot_ddd::now_ms() + delay };

    let stmt, err = kboot_orm::db_prepare(db, """
        UPDATE _kboot_jobs
        SET status = ?, available_at_ms = ?, lease_expires_at_ms = 0, last_error = ?
        WHERE id = ? AND status = 'running' AND lease_epoch = ?
        """);
    if kboot_ddd::is_err(err) {
        let _ = kboot_orm::db_rollback(db);
        return false, err;
    }
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, next_status);
    let _ = kboot_orm::sqlite_bind_int(stmt, 2, next_avail);
    let _ = kboot_orm::sqlite_bind_text(stmt, 3, reason);
    let _ = kboot_orm::sqlite_bind_text(stmt, 4, job.id[..]);
    let _ = kboot_orm::sqlite_bind_int(stmt, 5, job.lease_epoch);
    let _ = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);

    if kboot_orm::sqlite_changes(db.handle) == 0 {
        let _ = kboot_orm::db_rollback(db);
        return false, kboot_ddd::err_concurrency("stale job lease: job is no longer owned by this worker");
    }

    if dead && job.batch_id.len > 0 {
        let bstmt, be = kboot_orm::db_prepare(db, """
            UPDATE _kboot_job_batches
            SET failed_jobs = failed_jobs + 1,
                status = CASE WHEN completed_jobs + failed_jobs + 1 >= total_jobs THEN 'finished' ELSE status END
            WHERE id = ?
            """);
        if kboot_ddd::is_err(be) {
            let _ = kboot_orm::db_rollback(db);
            return dead, be;
        }
        let _ = kboot_orm::sqlite_bind_text(bstmt, 1, job.batch_id[..]);
        let _ = kboot_orm::sqlite_step(bstmt);
        kboot_orm::sqlite_finalize(bstmt);
    }
    let ec = kboot_orm::db_commit(db);
    return dead, ec;
}

// Replay a dead-lettered job back to 'pending' with fresh attempts.
fn job_replay_dead_letter(db: const kboot_orm::Db&, job_id: const u8[:], now_ms: i64) -> bool {
    let stmt, err = kboot_orm::db_prepare(db, """
        UPDATE _kboot_jobs
        SET status = 'pending', attempts = 0, available_at_ms = ?, lease_expires_at_ms = 0, last_error = ''
        WHERE id = ? AND status = 'failed'
        """);
    if kboot_ddd::is_err(err) { return false; }
    let _ = kboot_orm::sqlite_bind_int(stmt, 1, now_ms);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, job_id);
    let _ = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    return kboot_orm::sqlite_changes(db.handle) > 0;
}

fn queue_count_status(db: const kboot_orm::Db&, queue: const u8[:], status: const u8[:]) -> i64 {
    let stmt, err = kboot_orm::db_prepare(db, "SELECT COUNT(*) FROM _kboot_jobs WHERE queue = ? AND status = ?");
    if kboot_ddd::is_err(err) { return 0; }
    defer kboot_orm::sqlite_finalize(stmt);
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, queue);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, status);
    return if kboot_orm::sqlite_step(stmt) == kboot_orm::SQLITE_ROW { kboot_orm::sqlite_col_int(stmt, 0) } else { 0 };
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

// ---------------------------------------------------------------------------
// Compile-Time Declarative `@Job` Worker & `@Scheduled` Cron Auto-Discovery (v0.4.0)
// Workers live in `namespace kboot_jobs`:
//   @kboot_queue::Job("billing", 3)
//   fn kboot_jobs::charge_card(db: const kboot_orm::Db&, ctx: Ctx&, job: kboot_queue::ClaimedJob, payload: const u8[:]) -> kboot_ddd::DomainError
//   @kboot_queue::Scheduled("*/5 * * * *", "prune_sessions")
//   fn kboot_jobs::prune_sessions(db: const kboot_orm::Db&, ctx: Ctx&, now_ms: i64)
// ---------------------------------------------------------------------------

fn job_leaf_name(qualified: const u8[:]) -> const u8[:] {
    var pos: i64 = 0;
    loop {
        let sep = find(qualified[pos..], "::");
        if sep < 0 { return qualified[pos..]; }
        pos = pos + sep + 2;
    }
}

fn dispatch_registered_job<Ctx>(db: const kboot_orm::Db&, ctx: Ctx&, job: ClaimedJob,
                                payload: const u8[:]) -> bool, kboot_ddd::DomainError {
    const for <Name, Worker, Meta> in decorated<Job, namespace kboot_jobs> {
        let leaf = job_leaf_name(Name);
        let name_ok = (job.job_name[..] == Name) || (job.job_name[..] == leaf);
        let queue_ok = (Meta.queue == "*") || (Meta.queue == job.queue[..]);
        if name_ok && queue_ok {
            let herr = Worker(db, ctx, job, payload);
            if kboot_ddd::is_err(herr) {
                let _, ferr = job_fail(db, job, herr.message[..], 1000);
                return true, if kboot_ddd::is_err(ferr) { ferr } else { herr };
            }
            return true, job_complete(db, job);
        }
    }
    return false, kboot_ddd::err_not_found("job_handler", job.job_name[..]);
}

fn run_worker_once<Ctx>(db: const kboot_orm::Db&, ctx: Ctx&, queue: const u8[:],
                        now_ms: i64, lease_ms: i64) -> bool, kboot_ddd::DomainError {
    var job = ClaimedJob { .. };
    var payload: u8[>..] = [];
    let claimed, cerr = claim_next_with_lease(db, queue, now_ms, lease_ms, job, payload);
    if kboot_ddd::is_err(cerr) || !claimed { return false, cerr; }
    return dispatch_registered_job(db, ctx, job, payload[..]);
}

// Convert UTC epoch milliseconds to (minute, hour, dom, month, dow) using Howard Hinnant's civil-from-days.
fn utc_parts_from_ms(now_ms: i64) -> i64, i64, i64, i64, i64 {
    let sec = now_ms / 1000;
    let total_min = sec / 60;
    let minute = total_min % 60;
    let total_hr = total_min / 60;
    let hour = total_hr % 24;
    let days = total_hr / 24;
    let dow = (days + 4) % 7; // 1970-01-01 was Thursday (4); 0 = Sunday
    let z = days + 719468;
    let era = z / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let dom = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + (if mp < 10 { 3 } else { -9 });
    return minute, hour, dom, month, dow;
}

// Evaluate every `@Scheduled(cron, name)` task in `namespace kboot_jobs` and run due ones once per minute.
fn tick_scheduled_jobs<Ctx>(db: const kboot_orm::Db&, ctx: Ctx&, now_ms: i64) -> i64 {
    let minute, hour, dom, month, dow = utc_parts_from_ms(now_ms);
    let cur_min_start = (now_ms / 60000) * 60000;
    let next_min_start = cur_min_start + 60000;
    var ran: i64 = 0;
    const for <Name, Task, Meta> in decorated<Scheduled, namespace kboot_jobs> {
        if cron_matches(Meta.cron, minute, hour, dom, month, dow) {
            let _ = schedule_register(db, Meta.name, Meta.cron, 60000, cur_min_start);
            if schedule_claim_due(db, Meta.name, now_ms, next_min_start) {
                Task(db, ctx, now_ms);
                ran += 1;
            }
        }
    }
    return ran;
}

fn jobs_manifest_json(out: u8[>..]&) {
    out.append("{\"jobs\":[");
    var jc: i64 = 0;
    const for <Name, Worker, Meta> in decorated<Job, namespace kboot_jobs> {
        if jc > 0 { out.push(','); }
        out.append("{\"handler\":"); json::format_string(out, Name);
        out.append(",\"name\":"); json::format_string(out, job_leaf_name(Name));
        out.append(",\"queue\":"); json::format_string(out, Meta.queue);
        out.append(",\"max_retries\":"); json::format_int(out, Meta.max_retries);
        out.push('}');
        jc += 1;
    }
    out.append("],\"schedules\":[");
    var sc: i64 = 0;
    const for <Name, Task, Meta> in decorated<Scheduled, namespace kboot_jobs> {
        if sc > 0 { out.push(','); }
        out.append("{\"handler\":"); json::format_string(out, Name);
        out.append(",\"name\":"); json::format_string(out, Meta.name);
        out.append(",\"cron\":"); json::format_string(out, Meta.cron);
        out.push('}');
        sc += 1;
    }
    out.append("]}");
}
