// KBoot Queue & Task Scheduler — Durable DB-backed job queue (atomic claim,
// exponential backoff, dead-letter queue, job batches/chains) + Cron scheduler.

namespace kboot_queue;

import std;
import json;
import kboot_ddd;
import kboot_orm;
import ffi;
import tasks;
// Compile-Time Job & Schedule Decorators

// Async-First default job & schedule decorators (`on async fn`)
decorator Job(queue: const u8[:], max_retries: i64) on async fn;
decorator Scheduled(cron: const u8[:], name: const u8[:]) on async fn;

// Explicit synchronous escape-hatch decorators (`*Sync`, `on fn`)
decorator JobSync(queue: const u8[:], max_retries: i64) on fn;
decorator ScheduledSync(cron: const u8[:], name: const u8[:]) on fn;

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
            attempts BIGINT NOT NULL DEFAULT 0,
            max_retries BIGINT NOT NULL DEFAULT 3,
            lease_epoch BIGINT NOT NULL DEFAULT 0,
            lease_expires_at_ms BIGINT NOT NULL DEFAULT 0,
            batch_id TEXT NOT NULL DEFAULT '',
            chain_next_id TEXT NOT NULL DEFAULT '',
            idempotency_key TEXT NOT NULL DEFAULT '',
            available_at_ms BIGINT NOT NULL,
            reserved_at_ms BIGINT NOT NULL DEFAULT 0,
            completed_at_ms BIGINT NOT NULL DEFAULT 0,
            last_error TEXT NOT NULL DEFAULT '',
            created_at_ms BIGINT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_kboot_jobs_claim ON _kboot_jobs(queue, available_at_ms, created_at_ms) WHERE status = 'pending';
        CREATE INDEX IF NOT EXISTS idx_kboot_jobs_lease ON _kboot_jobs(queue, lease_expires_at_ms) WHERE status = 'running';
        CREATE INDEX IF NOT EXISTS idx_kboot_jobs_chain_next ON _kboot_jobs(chain_next_id) WHERE chain_next_id != '';
        CREATE UNIQUE INDEX IF NOT EXISTS idx_kboot_jobs_idem ON _kboot_jobs(queue, idempotency_key) WHERE idempotency_key != '';

        CREATE TABLE IF NOT EXISTS _kboot_job_batches (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            total_jobs BIGINT NOT NULL DEFAULT 0,
            completed_jobs BIGINT NOT NULL DEFAULT 0,
            failed_jobs BIGINT NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'running',
            created_at_ms BIGINT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS _kboot_schedules (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            cron_expr TEXT NOT NULL,
            interval_ms BIGINT NOT NULL DEFAULT 0,
            next_run_ms BIGINT NOT NULL,
            last_run_ms BIGINT NOT NULL DEFAULT 0,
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
    let jid = kboot_ddd::entity_id_new("job").raw;
    let now = kboot_ddd::now_ms();
    let eff_retries = if max_retries > 0 { max_retries } else { 1 };
    let avail = if delay_ms > 0 { kboot_orm::orm_sat_exp_ms(now, delay_ms) } else { now };
    if kboot_orm::sqlite_job_enqueue_fast(db.handle, jid[..], queue, job_name, payload_json, eff_retries, batch_id, avail, now) != 0 {
        return kboot_ddd::err_infra("job_enqueue_failed", "failed to insert job");
    }
    id_out.append(jid[..]);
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
    let eff_retries = if max_retries > 0 { max_retries } else { 1 };
    let avail = if delay_ms > 0 { kboot_orm::orm_sat_exp_ms(now, delay_ms) } else { now };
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
    let _ = kboot_orm::sqlite_bind_int(stmt, 5, eff_retries);
    let _ = kboot_orm::sqlite_bind_text(stmt, 6, batch_id);
    let _ = kboot_orm::sqlite_bind_text(stmt, 7, idempotency_key);
    let _ = kboot_orm::sqlite_bind_int(stmt, 8, avail);
    let _ = kboot_orm::sqlite_bind_int(stmt, 9, now);
    let rci = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    if rci != kboot_orm::SQLITE_DONE {
        return false, kboot_ddd::err_infra("job_enqueue_failed", "failed inserting unique job");
    }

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
    let rcs = kboot_orm::sqlite_step(sel);
    if rcs == kboot_orm::SQLITE_ROW {
        kboot_orm::stmt_text(sel, 0, id_out);
    } else if rcs != kboot_orm::SQLITE_DONE {
        return false, kboot_ddd::err_infra("job_enqueue_lookup_failed", "failed looking up existing unique job");
    }
    return false, kboot_ddd::ok_err();
}

// Append a chained dependent job that stays in 'waiting_chain' until `parent_job_id` completes (max depth 64).
fn enqueue_chain_next(db: const kboot_orm::Db&, parent_job_id: const u8[:], queue: const u8[:],
                      job_name: const u8[:], payload_json: const u8[:], max_retries: i64,
                      child_id_out: u8[>..]&) -> kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return eb; }
    // Verify chain depth < 64 so cascade fail/restore never silently truncates descendants
    var anc_id: u8[>..] = [];
    anc_id.append(parent_job_id);
    var depth: i64 = 1;
    while depth < 64 {
        let psel, eps = kboot_orm::db_prepare(db, "SELECT id FROM _kboot_jobs WHERE chain_next_id = ? LIMIT 1");
        if kboot_ddd::is_err(eps) { let _ = kboot_orm::db_rollback(db); return eps; }
        let _ = kboot_orm::sqlite_bind_text(psel, 1, anc_id[..]);
        var prev_id: u8[>..] = [];
        let prc = kboot_orm::sqlite_step(psel);
        if prc == kboot_orm::SQLITE_ROW { kboot_orm::stmt_text(psel, 0, prev_id); }
        kboot_orm::sqlite_finalize(psel);
        if prc == kboot_orm::SQLITE_DONE { break; }
        if prc != kboot_orm::SQLITE_ROW {
            let _ = kboot_orm::db_rollback(db);
            return kboot_ddd::err_infra("chain_depth_query_failed", "failed inspecting job chain ancestry");
        }
        depth += 1;
        anc_id.clear();
        anc_id.append(prev_id[..]);
    }
    if depth >= 64 {
        let _ = kboot_orm::db_rollback(db);
        return kboot_ddd::err_validation("chain_depth", "job chain depth exceeds maximum of 64 hops");
    }
    let cid = kboot_ddd::entity_id_new("job");
    let now = kboot_ddd::now_ms();
    let eff_retries = if max_retries > 0 { max_retries } else { 1 };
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
    let _ = kboot_orm::sqlite_bind_int(ins, 5, eff_retries);
    let _ = kboot_orm::sqlite_bind_int(ins, 6, now);
    let _ = kboot_orm::sqlite_bind_int(ins, 7, now);
    let rci = kboot_orm::sqlite_step(ins);
    kboot_orm::sqlite_finalize(ins);
    if rci != kboot_orm::SQLITE_DONE {
        let _ = kboot_orm::db_rollback(db);
        return kboot_ddd::err_infra("chain_insert_failed", "failed creating chained job");
    }

    let lnk, el = kboot_orm::db_prepare(db,
        "UPDATE _kboot_jobs SET chain_next_id = ? WHERE id = ? AND status IN ('pending', 'running', 'waiting_chain') AND chain_next_id = ''");
    if kboot_ddd::is_err(el) { let _ = kboot_orm::db_rollback(db); return el; }
    let _ = kboot_orm::sqlite_bind_text(lnk, 1, cid.raw[..]);
    let _ = kboot_orm::sqlite_bind_text(lnk, 2, parent_job_id);
    let rcl = kboot_orm::sqlite_step(lnk);
    kboot_orm::sqlite_finalize(lnk);
    if rcl != kboot_orm::SQLITE_DONE {
        let _ = kboot_orm::db_rollback(db);
        return kboot_ddd::err_infra("chain_link_failed", "failed linking chained job");
    }
    if kboot_orm::sqlite_changes(db.handle) == 0 {
        let _ = kboot_orm::db_rollback(db);
        return kboot_ddd::err_conflict("chain_parent_invalid", "parent job not found, terminal, or already chained");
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
fn cascade_chain_update(db: const kboot_orm::Db&, start_next_id: const u8[:],
                        upd_sql: const u8[:], err_code: const u8[:], err_msg: const u8[:]) -> kboot_ddd::DomainError {
    var cur_id: u8[>..] = [];
    cur_id.append(start_next_id);
    for _ in 64 {
        if cur_id.len == 0 { break; }
        var next_hop: u8[>..] = [];
        let sel, es = kboot_orm::db_prepare(db, "SELECT chain_next_id FROM _kboot_jobs WHERE id = ? LIMIT 1");
        if kboot_ddd::is_err(es) { return es; }
        let _ = kboot_orm::sqlite_bind_text(sel, 1, cur_id[..]);
        let rcs = kboot_orm::sqlite_step(sel);
        if rcs == kboot_orm::SQLITE_ROW {
            kboot_orm::stmt_text(sel, 0, next_hop);
        }
        kboot_orm::sqlite_finalize(sel);
        if rcs != kboot_orm::SQLITE_ROW && rcs != kboot_orm::SQLITE_DONE {
            return kboot_ddd::err_infra(err_code, err_msg);
        }

        let upd, eu = kboot_orm::db_prepare(db, upd_sql);
        if kboot_ddd::is_err(eu) { return eu; }
        let _ = kboot_orm::sqlite_bind_text(upd, 1, cur_id[..]);
        let rcu = kboot_orm::sqlite_step(upd);
        kboot_orm::sqlite_finalize(upd);
        if rcu != kboot_orm::SQLITE_DONE {
            return kboot_ddd::err_infra(err_code, err_msg);
        }
        cur_id.clear();
        cur_id.append(next_hop[..]);
    }
    return kboot_ddd::ok_err();
}

// Cascade parent terminal failure transitively across waiting_chain descendants (up to 64 hops).
fn cascade_fail_chain(db: const kboot_orm::Db&, start_next_id: const u8[:]) -> kboot_ddd::DomainError {
    return cascade_chain_update(db, start_next_id,
        "UPDATE _kboot_jobs SET status = 'failed', last_error = 'parent_job_failed' WHERE id = ? AND status = 'waiting_chain'",
        "chain_cascade_failed", "failed cascading parent failure to chained job");
}

// Restore downstream jobs that were cascade-failed when a dead-lettered parent is replayed.
fn cascade_restore_chain(db: const kboot_orm::Db&, start_next_id: const u8[:]) -> kboot_ddd::DomainError {
    return cascade_chain_update(db, start_next_id,
        "UPDATE _kboot_jobs SET status = 'waiting_chain', last_error = '' WHERE id = ? AND status = 'failed' AND last_error = 'parent_job_failed'",
        "chain_restore_failed", "failed restoring chained job on dead-letter replay");
}

// and update their batch counters; remaining jobs return to 'pending' for retry.
fn reclaim_expired_leases(db: const kboot_orm::Db&, queue: const u8[:], now_ms: i64) -> i64, kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return 0, eb; }

    // 1. Dead-letter expired jobs that have exhausted attempts, updating batch counters & cancelling chained children atomically
    let sel_dead, ed = kboot_orm::db_prepare(db, """
        SELECT id, batch_id, chain_next_id FROM _kboot_jobs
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
    var dead_chains: u8[..63][>..<] = [];
    var s_dead_rc: i32 = kboot_orm::SQLITE_DONE;
    loop {
        s_dead_rc = kboot_orm::sqlite_step(sel_dead);
        if s_dead_rc != kboot_orm::SQLITE_ROW { break; }
        var jid: u8[>..] = []; kboot_orm::stmt_text(sel_dead, 0, jid);
        var bid: u8[>..] = []; kboot_orm::stmt_text(sel_dead, 1, bid);
        var cid: u8[>..] = []; kboot_orm::stmt_text(sel_dead, 2, cid);
        dead_ids.push(kboot_ddd::clip(jid[..], 63));
        dead_bats.push(kboot_ddd::clip(bid[..], 63));
        dead_chains.push(kboot_ddd::clip(cid[..], 63));
    }
    kboot_orm::sqlite_finalize(sel_dead);
    if s_dead_rc != kboot_orm::SQLITE_DONE {
        let _ = kboot_orm::db_rollback(db);
        return 0, kboot_ddd::err_infra("reclaim_select_failed", "failed scanning expired dead jobs");
    }

    var reclaimed: i64 = 0;
    for i in dead_ids.len {
        let udead, eud = kboot_orm::db_prepare(db, """
            UPDATE _kboot_jobs
            SET status = 'failed', lease_expires_at_ms = 0, last_error = 'lease_expired_max_retries'
            WHERE id = ? AND status = 'running'
            """);
        if kboot_ddd::is_err(eud) {
            let _ = kboot_orm::db_rollback(db);
            return 0, eud;
        }
        let _ = kboot_orm::sqlite_bind_text(udead, 1, dead_ids[i][..]);
        let urc = kboot_orm::sqlite_step(udead);
        kboot_orm::sqlite_finalize(udead);
        if urc != kboot_orm::SQLITE_DONE {
            let _ = kboot_orm::db_rollback(db);
            return 0, kboot_ddd::err_infra("job_reclaim_failed", "failed dead-lettering expired job");
        }
        if kboot_orm::sqlite_changes(db.handle) > 0 {
            reclaimed += 1;
            if dead_bats[i].len > 0 {
                let bstmt, be = kboot_orm::db_prepare(db, """
                    UPDATE _kboot_job_batches
                    SET failed_jobs = failed_jobs + 1,
                        status = CASE WHEN completed_jobs + failed_jobs + 1 >= total_jobs THEN 'finished' ELSE status END
                    WHERE id = ?
                    """);
                if kboot_ddd::is_err(be) {
                    let _ = kboot_orm::db_rollback(db);
                    return 0, be;
                }
                let _ = kboot_orm::sqlite_bind_text(bstmt, 1, dead_bats[i][..]);
                let brc = kboot_orm::sqlite_step(bstmt);
                kboot_orm::sqlite_finalize(bstmt);
                if brc != kboot_orm::SQLITE_DONE {
                    let _ = kboot_orm::db_rollback(db);
                    return 0, kboot_ddd::err_infra("batch_update_failed", "failed updating batch counter");
                }
            }
            if dead_chains[i].len > 0 {
                let ecf = cascade_fail_chain(db, dead_chains[i][..]);
                if kboot_ddd::is_err(ecf) {
                    let _ = kboot_orm::db_rollback(db);
                    return 0, ecf;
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
    let rcu = kboot_orm::sqlite_step(upd);
    kboot_orm::sqlite_finalize(upd);
    if rcu != kboot_orm::SQLITE_DONE {
        let _ = kboot_orm::db_rollback(db);
        return 0, kboot_ddd::err_infra("job_reclaim_failed", "failed requeuing expired jobs");
    }
    reclaimed += kboot_orm::sqlite_changes(db.handle);

    let ec = kboot_orm::db_commit(db);
    if kboot_ddd::is_err(ec) {
        return 0, ec;
    }
    return reclaimed, kboot_ddd::ok_err();
}

// Atomically claim the next ready job in `queue` with a monotonic lease_epoch fence.
fn claim_next_with_lease(db: const kboot_orm::Db&, queue: const u8[:], now_ms: i64, lease_ms: i64,
                         job_out: ClaimedJob&, payload_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    if lease_ms <= 0 {
        return false, kboot_ddd::err_validation("lease_ms", "job lease_ms must be positive");
    }
    var meta: i64[3] = [0; 3];
    var id_b: u8[>..] = [];
    var nm_b: u8[>..] = [];
    var bt_b: u8[>..] = [];
    var ch_b: u8[>..] = [];
    payload_out.clear();
    let rc = kboot_orm::sqlite_job_claim_fast(db.handle, queue, now_ms, lease_ms, meta, id_b, nm_b, payload_out, bt_b, ch_b);
    if rc < 0 { return false, kboot_ddd::err_infra("job_claim_failed", "failed claiming job"); }
    if rc == 0 { return false, kboot_ddd::ok_err(); }
    job_out = ClaimedJob {
        id: kboot_ddd::clip(id_b[..], 63),
        queue: kboot_ddd::clip(queue, 63),
        job_name: kboot_ddd::clip(nm_b[..], 127),
        attempts: meta[0],
        max_retries: meta[1],
        lease_epoch: meta[2],
        batch_id: kboot_ddd::clip(bt_b[..], 63),
        chain_next_id: kboot_ddd::clip(ch_b[..], 63),
    };
    return true, kboot_ddd::ok_err();
}

// Atomically claim the next ready job in `queue` with default 30s lease.
fn claim_next(db: const kboot_orm::Db&, queue: const u8[:], now_ms: i64,
              job_out: ClaimedJob&, payload_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    return claim_next_with_lease(db, queue, now_ms, 30000, job_out, payload_out);
}

// Atomically complete a claimed job ONLY while caller owns (status='running', lease_epoch).
// Always reads live `chain_next_id` inside the transaction so children attached while running are never stranded.
fn job_complete(db: const kboot_orm::Db&, job: ClaimedJob) -> kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return eb; }

    var live_chain: u8[>..] = [];
    let csel, ecs = kboot_orm::db_prepare(db, "SELECT chain_next_id FROM _kboot_jobs WHERE id = ? LIMIT 1");
    if kboot_ddd::is_err(ecs) {
        let _ = kboot_orm::db_rollback(db);
        return ecs;
    }
    let _ = kboot_orm::sqlite_bind_text(csel, 1, job.id[..]);
    let csrc = kboot_orm::sqlite_step(csel);
    if csrc == kboot_orm::SQLITE_ROW {
        kboot_orm::stmt_text(csel, 0, live_chain);
    }
    kboot_orm::sqlite_finalize(csel);
    if csrc != kboot_orm::SQLITE_ROW {
        let _ = kboot_orm::db_rollback(db);
        if csrc == kboot_orm::SQLITE_DONE {
            return kboot_ddd::err_concurrency("stale job lease: job no longer exists");
        }
        return kboot_ddd::err_infra("job_chain_read_failed", "failed reading live chain_next_id before job completion");
    }

    let now = kboot_ddd::now_ms();
    let stmt, err = kboot_orm::db_prepare(db, """
        UPDATE _kboot_jobs
        SET status = 'completed', completed_at_ms = ?, lease_expires_at_ms = 0
        WHERE id = ? AND status = 'running' AND lease_epoch = ?
        """);
    if kboot_ddd::is_err(err) {
        let _ = kboot_orm::db_rollback(db);
        return err;
    }
    let _ = kboot_orm::sqlite_bind_int(stmt, 1, now);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, job.id[..]);
    let _ = kboot_orm::sqlite_bind_int(stmt, 3, job.lease_epoch);
    let rcs = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    if rcs != kboot_orm::SQLITE_DONE {
        let _ = kboot_orm::db_rollback(db);
        return kboot_ddd::err_infra("job_complete_failed", "failed updating completed job");
    }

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
        let rcb = kboot_orm::sqlite_step(bstmt);
        kboot_orm::sqlite_finalize(bstmt);
        if rcb != kboot_orm::SQLITE_DONE {
            let _ = kboot_orm::db_rollback(db);
            return kboot_ddd::err_infra("batch_update_failed", "failed incrementing completed batch count");
        }
    }
    let next_id = if live_chain.len > 0 { live_chain[..] } else { job.chain_next_id[..] };
    if next_id.len > 0 {
        let cstmt, ce = kboot_orm::db_prepare(db, """
            UPDATE _kboot_jobs
            SET status = 'pending', available_at_ms = ?
            WHERE id = ? AND status = 'waiting_chain'
            """);
        if kboot_ddd::is_err(ce) {
            let _ = kboot_orm::db_rollback(db);
            return ce;
        }
        let _ = kboot_orm::sqlite_bind_int(cstmt, 1, now);
        let _ = kboot_orm::sqlite_bind_text(cstmt, 2, next_id);
        let rcc = kboot_orm::sqlite_step(cstmt);
        kboot_orm::sqlite_finalize(cstmt);
        if rcc != kboot_orm::SQLITE_DONE {
            let _ = kboot_orm::db_rollback(db);
            return kboot_ddd::err_infra("chain_wake_failed", "failed waking chained child job");
        }
    }
    let ec = kboot_orm::db_commit(db);
    return ec;
}

// Fail a job (fenced by lease_epoch): schedules exponential backoff retry if attempts < max_retries,
// otherwise moves atomically to dead-letter ('failed'), updates batch counters, and fails waiting chain child.
fn job_fail(db: const kboot_orm::Db&, job: ClaimedJob, reason: const u8[:], base_backoff_ms: i64) -> bool, kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }

    var live_chain: u8[>..] = [];
    let csel, ecs = kboot_orm::db_prepare(db, "SELECT chain_next_id FROM _kboot_jobs WHERE id = ? LIMIT 1");
    if kboot_ddd::is_err(ecs) {
        let _ = kboot_orm::db_rollback(db);
        return false, ecs;
    }
    let _ = kboot_orm::sqlite_bind_text(csel, 1, job.id[..]);
    let csrc = kboot_orm::sqlite_step(csel);
    if csrc == kboot_orm::SQLITE_ROW {
        kboot_orm::stmt_text(csel, 0, live_chain);
    }
    kboot_orm::sqlite_finalize(csel);
    if csrc != kboot_orm::SQLITE_ROW {
        let _ = kboot_orm::db_rollback(db);
        if csrc == kboot_orm::SQLITE_DONE {
            return false, kboot_ddd::err_concurrency("stale job lease: job no longer exists");
        }
        return false, kboot_ddd::err_infra("job_chain_read_failed", "failed reading live chain_next_id before job failure");
    }

    let dead = job.attempts >= job.max_retries;
    let next_status = if dead { "failed" } else { "pending" };
    let safe_base = clamp(base_backoff_ms, 0, 86400000);
    let shift = clamp(job.attempts - 1, 0, 10);
    let delay = safe_base * (1 << shift);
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
    let rcs = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    if rcs != kboot_orm::SQLITE_DONE {
        let _ = kboot_orm::db_rollback(db);
        return false, kboot_ddd::err_infra("job_fail_failed", "failed updating failed job");
    }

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
        let rcb = kboot_orm::sqlite_step(bstmt);
        kboot_orm::sqlite_finalize(bstmt);
        if rcb != kboot_orm::SQLITE_DONE {
            let _ = kboot_orm::db_rollback(db);
            return dead, kboot_ddd::err_infra("batch_update_failed", "failed updating batch failure count");
        }
    }
    let next_id = if live_chain.len > 0 { live_chain[..] } else { job.chain_next_id[..] };
    if dead && next_id.len > 0 {
        let ecf = cascade_fail_chain(db, next_id);
        if kboot_ddd::is_err(ecf) {
            let _ = kboot_orm::db_rollback(db);
            return dead, ecf;
        }
    }
    let ec = kboot_orm::db_commit(db);
    return dead, ec;
}

// Replay a dead-lettered job back to 'pending' with fresh attempts and atomically roll back batch failed_jobs & cascade-failed children.
// Refuses to replay any chained child whose predecessor is not 'completed'.
fn job_replay_dead_letter(db: const kboot_orm::Db&, job_id: const u8[:], now_ms: i64) -> bool {
    if kboot_ddd::is_err(kboot_orm::db_begin(db)) { return false; }
    var batch_id: u8[>..] = [];
    var chain_next: u8[>..] = [];
    let sel, es = kboot_orm::db_prepare(db, """
        SELECT batch_id, chain_next_id FROM _kboot_jobs
        WHERE id = ? AND status = 'failed'
          AND NOT EXISTS (SELECT 1 FROM _kboot_jobs p WHERE p.chain_next_id = _kboot_jobs.id AND p.status != 'completed')
        LIMIT 1
        """);
    if kboot_ddd::is_err(es) { let _ = kboot_orm::db_rollback(db); return false; }
    let _ = kboot_orm::sqlite_bind_text(sel, 1, job_id);
    if kboot_orm::sqlite_step(sel) != kboot_orm::SQLITE_ROW {
        kboot_orm::sqlite_finalize(sel);
        let _ = kboot_orm::db_rollback(db);
        return false;
    }
    kboot_orm::stmt_text(sel, 0, batch_id);
    kboot_orm::stmt_text(sel, 1, chain_next);
    kboot_orm::sqlite_finalize(sel);

    let stmt, err = kboot_orm::db_prepare(db, """
        UPDATE _kboot_jobs
        SET status = 'pending', attempts = 0, available_at_ms = ?, lease_expires_at_ms = 0, last_error = ''
        WHERE id = ? AND status = 'failed'
          AND NOT EXISTS (SELECT 1 FROM _kboot_jobs p WHERE p.chain_next_id = _kboot_jobs.id AND p.status != 'completed')
        """);
    if kboot_ddd::is_err(err) { let _ = kboot_orm::db_rollback(db); return false; }
    let _ = kboot_orm::sqlite_bind_int(stmt, 1, now_ms);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, job_id);
    let rc = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    if rc != kboot_orm::SQLITE_DONE || kboot_orm::sqlite_changes(db.handle) == 0 {
        let _ = kboot_orm::db_rollback(db);
        return false;
    }
    if batch_id.len > 0 {
        let bstmt, be = kboot_orm::db_prepare(db, """
            UPDATE _kboot_job_batches
            SET failed_jobs = CASE WHEN failed_jobs > 0 THEN failed_jobs - 1 ELSE 0 END,
                status = 'running'
            WHERE id = ?
            """);
        if kboot_ddd::is_err(be) { let _ = kboot_orm::db_rollback(db); return false; }
        let _ = kboot_orm::sqlite_bind_text(bstmt, 1, batch_id[..]);
        let rcb = kboot_orm::sqlite_step(bstmt);
        kboot_orm::sqlite_finalize(bstmt);
        if rcb != kboot_orm::SQLITE_DONE { let _ = kboot_orm::db_rollback(db); return false; }
    }
    if chain_next.len > 0 {
        if kboot_ddd::is_err(cascade_restore_chain(db, chain_next[..])) {
            let _ = kboot_orm::db_rollback(db);
            return false;
        }
    }
    if kboot_ddd::is_err(kboot_orm::db_commit(db)) {
        return false;
    }
    return true;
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
// Supports *, */step, lo-hi/step, start/step, comma lists, wrap ranges, and dow 7 == 0 (Sun).
// ---------------------------------------------------------------------------

checkfree fn cron_parse_nonneg(s: const u8[:]) -> i64, bool {
    guard s.len > 0 && s.len <= 18 else { return 0, false; }
    var acc: i64 = 0;
    for i in 0..s.len {
        let c = s[i];
        guard c >= '0' && c <= '9' else { return 0, false; }
        acc = acc * 10 + (c - '0');
    }
    return acc, true;
}

fn cron_field_matches_bounded(expr: const u8[:], val: i64, min_v: i64, max_v: i64, is_dow: bool) -> bool {
    if val < min_v || val > max_v { return false; }
    let e = trim(expr);
    if e.len == 0 { return false; }
    if e == "*" { return true; }
    let parse_max = if is_dow { 7 } else { max_v };
    var matched = false;
    var pos: i64 = 0;
    while pos <= e.len {
        let comma = find(e[pos..], ",");
        let end = if comma < 0 { e.len } else { pos + comma };
        let part = trim(e[pos..end]);
        if part.len == 0 { return false; }
        let slash = find(part, "/");
        var step: i64 = 1;
        var base = part;
        if slash >= 0 {
            let st, oks = cron_parse_nonneg(part[slash + 1..]);
            if !oks || st <= 0 { return false; }
            step = st;
            base = part[..slash];
        }
        if base == "*" {
            if ((val - min_v) % step) == 0 { matched = true; }
        } else {
            let dash = find(base, "-");
            if dash >= 0 {
                var lo, ok1 = cron_parse_nonneg(base[..dash]);
                var hi, ok2 = cron_parse_nonneg(base[dash + 1..]);
                if !ok1 || !ok2 || lo < min_v || lo > parse_max || hi < min_v || hi > parse_max { return false; }
                if is_dow && lo == 0 && hi == 7 {
                    if val >= 0 && val <= 6 && (val % step) == 0 { matched = true; }
                } else {
                    if is_dow {
                        if lo == 7 { lo = 0; }
                        if hi == 7 { hi = 0; }
                    }
                    if lo <= hi {
                        if val >= lo && val <= hi && ((val - lo) % step) == 0 { matched = true; }
                    } else {
                        if val >= lo && val <= max_v && ((val - lo) % step) == 0 { matched = true; }
                        if val >= min_v && val <= hi && (((val - min_v) + (max_v - lo + 1)) % step) == 0 { matched = true; }
                    }
                }
            } else {
                var exact, ok = cron_parse_nonneg(base);
                if !ok || exact < min_v || exact > parse_max { return false; }
                if is_dow && exact == 7 { exact = 0; }
                if slash >= 0 {
                    if val >= exact && val <= max_v && ((val - exact) % step) == 0 { matched = true; }
                } else if val == exact {
                    matched = true;
                }
            }
        }
        if comma < 0 { break; }
        pos = end + 1;
    }
    return matched;
}

fn cron_field_matches(expr: const u8[:], val: i64) -> bool {
    return cron_field_matches_bounded(expr, val, 0, 59, false);
}

fn cron_matches(expr: const u8[:], minute: i64, hour: i64, dom: i64, month: i64, dow: i64) -> bool {
    let vals: i64[5] = [minute, hour, dom, month, dow];
    let mins: i64[5] = [0, 0, 1, 1, 0];
    let maxs: i64[5] = [59, 23, 31, 12, 6];
    var pos: i64 = 0;
    var field_idx: i64 = 0;
    while pos < expr.len {
        while pos < expr.len && (expr[pos] == ' ' || expr[pos] == '\t') { pos += 1; }
        if pos >= expr.len { break; }
        if field_idx >= 5 { return false; }
        var end = pos;
        while end < expr.len && expr[end] != ' ' && expr[end] != '\t' { end += 1; }
        if !cron_field_matches_bounded(expr[pos..end], vals[field_idx], mins[field_idx], maxs[field_idx], field_idx == 4) {
            return false;
        }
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
    if kboot_orm::sqlite_step(stmt) != kboot_orm::SQLITE_DONE {
        return kboot_ddd::err_infra("schedule_register_failed", "failed registering schedule");
    }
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
    let rc = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    if rc != kboot_orm::SQLITE_DONE { return false; }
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

fn dispatch_registered_job_sync<Ctx>(db: const kboot_orm::Db&, ctx: Ctx&, job: ClaimedJob,
                                     payload: const u8[:]) -> bool, kboot_ddd::DomainError {
    const for <Name, Worker, Meta> in decorated<JobSync, namespace kboot_jobs> {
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
    let _, _ = job_fail(db, job, "unregistered job handler", 1000);
    return false, kboot_ddd::err_not_found("job_handler", job.job_name[..]);
}

fn run_worker_once_sync<Ctx>(db: const kboot_orm::Db&, ctx: Ctx&, queue: const u8[:],
                             now_ms: i64, lease_ms: i64) -> bool, kboot_ddd::DomainError {
    var job = ClaimedJob { .. };
    var payload: u8[>..] = [];
    let claimed, cerr = claim_next_with_lease(db, queue, now_ms, lease_ms, job, payload);
    if kboot_ddd::is_err(cerr) || !claimed { return false, cerr; }
    return dispatch_registered_job_sync(db, ctx, job, payload[..]);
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

// Evaluate every `@ScheduledSync(cron, name)` task in `namespace kboot_jobs` and run due ones once per minute.
fn tick_scheduled_jobs_sync<Ctx>(db: const kboot_orm::Db&, ctx: Ctx&, now_ms: i64) -> i64 {
    let minute, hour, dom, month, dow = utc_parts_from_ms(now_ms);
    let cur_min_start = (now_ms / 60000) * 60000;
    let next_min_start = cur_min_start + 60000;
    var ran: i64 = 0;
    const for <Name, Task, Meta> in decorated<ScheduledSync, namespace kboot_jobs> {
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

// Async-First scheduler tick for `@Scheduled(cron, name)` in `namespace kboot_jobs`.
async fn tick_scheduled_jobs<Ctx>(db: kboot_orm::Db, ctx: const Ctx&, now_ms: i64) -> i64 {
    let minute, hour, dom, month, dow = utc_parts_from_ms(now_ms);
    let cur_min_start = (now_ms / 60000) * 60000;
    let next_min_start = cur_min_start + 60000;
    var ran: i64 = 0;
    const for <Name, Task, Meta> in decorated<Scheduled, namespace kboot_jobs> {
        if cron_matches(Meta.cron, minute, hour, dom, month, dow) {
            let _ = schedule_register(db, Meta.name, Meta.cron, 60000, cur_min_start);
            if schedule_claim_due(db, Meta.name, now_ms, next_min_start) {
                await Task(db, ctx, now_ms);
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
    const for <Name, Worker, Meta> in decorated<JobSync, namespace kboot_jobs> {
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
    const for <Name, Task, Meta> in decorated<ScheduledSync, namespace kboot_jobs> {
        if sc > 0 { out.push(','); }
        out.append("{\"handler\":"); json::format_string(out, Name);
        out.append(",\"name\":"); json::format_string(out, Meta.name);
        out.append(",\"cron\":"); json::format_string(out, Meta.cron);
        out.push('}');
        sc += 1;
    }
    out.append("]}");
}

// ---------------------------------------------------------------------------
// Fluent UFCS Chaining API on `ClaimedJob`
// ---------------------------------------------------------------------------

fn complete(job: ClaimedJob, db: const kboot_orm::Db&) -> kboot_ddd::DomainError {
    return job_complete(db, job);
}

fn fail(job: ClaimedJob, db: const kboot_orm::Db&, err_msg: const u8[:], base_backoff_ms: i64) -> bool, kboot_ddd::DomainError {
    return job_fail(db, job, err_msg, base_backoff_ms);
}

// ---------------------------------------------------------------------------
// Async-First `@Job` Worker & Disposable `JobLeaseGuard` (`using var lease = ...`)
// (Formally verified by specs/tla/AsyncJobLeaseCancel.tla)
// ---------------------------------------------------------------------------

// Fixed-layout (`AK_FIXED`), cancel-safe disposable job lease guard.
// If an async worker returns false OR is cancelled mid-await before `job_lease_complete` succeeds,
// `dispose()` automatically marks the job failed/requeued with lease_epoch fencing (zero stranded leases!).
struct JobLeaseGuard {
    db: kboot_orm::Db = kboot_orm::Db { .. },
    job_id: u8[64] = [0; 64],
    job_id_len: i32 = 0,
    queue: u8[64] = [0; 64],
    queue_len: i32 = 0,
    job_name: u8[64] = [0; 64],
    job_name_len: i32 = 0,
    batch_id: u8[64] = [0; 64],
    batch_id_len: i32 = 0,
    chain_next_id: u8[64] = [0; 64],
    chain_next_id_len: i32 = 0,
    lease_epoch: i64 = 0,
    attempts: i64 = 0,
    max_retries: i64 = 3,
    active: bool = false,
    completed: bool = false,
}

fn queue_copy_fixed(dst: u8[:], len_out: i32&, src: const u8[:]) {
    let n = if src.len > dst.len { dst.len } else { src.len };
    for i in n { dst[i] = src[i]; }
    len_out = n as! i32;
}

fn job_lease_to_claimed(g: const JobLeaseGuard&) -> ClaimedJob {
    return ClaimedJob {
        id: kboot_ddd::clip(g.job_id[..g.job_id_len], 63),
        queue: kboot_ddd::clip(g.queue[..g.queue_len], 63),
        job_name: kboot_ddd::clip(g.job_name[..g.job_name_len], 63),
        attempts: g.attempts,
        max_retries: g.max_retries,
        lease_epoch: g.lease_epoch,
        batch_id: kboot_ddd::clip(g.batch_id[..g.batch_id_len], 63),
        chain_next_id: kboot_ddd::clip(g.chain_next_id[..g.chain_next_id_len], 63),
    };
}

fn job_lease_claim_using(db: kboot_orm::Db, queue: const u8[:], now_ms: i64, lease_ms: i64,
                         payload_out: u8[>..]&) -> JobLeaseGuard {
    var job = ClaimedJob { .. };
    payload_out.clear();
    let ok, err = claim_next_with_lease(db, queue, now_ms, lease_ms, job, payload_out);
    if !ok || kboot_ddd::is_err(err) { return JobLeaseGuard { .. }; }
    var g = JobLeaseGuard {
        db: db,
        lease_epoch: job.lease_epoch,
        attempts: job.attempts,
        max_retries: job.max_retries,
        active: true,
        completed: false,
        ..
    };
    queue_copy_fixed(g.job_id[..], g.job_id_len, job.id[..]);
    queue_copy_fixed(g.queue[..], g.queue_len, job.queue[..]);
    queue_copy_fixed(g.job_name[..], g.job_name_len, job.job_name[..]);
    queue_copy_fixed(g.batch_id[..], g.batch_id_len, job.batch_id[..]);
    queue_copy_fixed(g.chain_next_id[..], g.chain_next_id_len, job.chain_next_id[..]);
    return g;
}

fn job_lease_complete(g: JobLeaseGuard&) -> bool {
    if !g.active || g.completed { return false; }
    let cj = job_lease_to_claimed(g);
    let err = job_complete(g.db, cj);
    if !kboot_ddd::is_err(err) {
        g.completed = true;
        g.active = false;
        return true;
    }
    return false;
}

fn job_lease_fail(g: JobLeaseGuard&, reason: const u8[:], base_backoff_ms: i64 = 1000) -> bool {
    if !g.active || g.completed { return false; }
    g.active = false;
    let cj = job_lease_to_claimed(g);
    let dead, _ = job_fail(g.db, cj, reason, base_backoff_ms);
    return dead;
}

fn dispose(g: JobLeaseGuard&) {
    if g.active && !g.completed {
        g.active = false;
        let cj = job_lease_to_claimed(g);
        let _, _ = job_fail(g.db, cj, "async_worker_cancelled_or_unsettled", 100);
    }
}

// Primary Async-First job worker runner using `using var lease = job_lease_claim_using(...)`.
// Handler signature in `namespace kboot_jobs`:
//   @Job("default", 3)
//   async fn kboot_jobs::my_job(db: kboot_orm::Db, ctx: const Ctx&, job_id: const u8[:], payload: const u8[:]) -> bool
async fn run_worker_once<Ctx>(db: kboot_orm::Db, ctx: const Ctx&, queue: const u8[:],
                              now_ms: i64, lease_ms: i64) -> bool {
    var payload: u8[>..] = [];
    using var lease = job_lease_claim_using(db, queue, now_ms, lease_ms, payload);
    if !lease.active { return false; }
    const for <Name, Worker, Meta> in decorated<Job, namespace kboot_jobs> {
        let leaf = job_leaf_name(Name);
        let name_ok = (lease.job_name[..lease.job_name_len] == Name) || (lease.job_name[..lease.job_name_len] == leaf);
        let queue_ok = (Meta.queue == "*") || (Meta.queue == lease.queue[..lease.queue_len]);
        if name_ok && queue_ok {
            let ok = await Worker(db, ctx, lease.job_id[..lease.job_id_len], payload[..]);
            if ok {
                let _ = job_lease_complete(lease);
            } else {
                let _ = job_lease_fail(lease, "async_job_returned_false", 100);
            }
            return true;
        }
    }
    let _ = job_lease_fail(lease, "unregistered_async_job_handler", 100);
    return false;
}

async fn run_async_worker_once<Ctx>(db: kboot_orm::Db, ctx: const Ctx&, queue: const u8[:],
                                    now_ms: i64, lease_ms: i64) -> bool {
    return await run_worker_once(db, ctx, queue, now_ms, lease_ms);
}

// ---------------------------------------------------------------------------
// Bounded Concurrent Async Worker Pool & Graceful Drain (`WorkerPoolControl`)
// Formally verified by specs/tla/AsyncWorkerPoolDrain.tla
// ---------------------------------------------------------------------------

// Slab layout (6 x i64 words = 48 bytes):
// [0]=stopping, [1]=in_flight, [2]=claimed, [3]=completed, [4]=failed, [5]=max_concurrency
struct WorkerPoolControl {
    ptr: u64 = 0,
}

fn worker_pool_control_open(max_concurrency: i64 = 4) -> WorkerPoolControl {
    let mc = if max_concurrency < 1 { 1 } else if max_concurrency > 64 { 64 } else { max_concurrency };
    let p = ffi::alloc(48);
    if p == 0 { return WorkerPoolControl { ptr: 0 }; }
    ffi::atomic_store_i64(p + 0, 0);
    ffi::atomic_store_i64(p + 8, 0);
    ffi::atomic_store_i64(p + 16, 0);
    ffi::atomic_store_i64(p + 24, 0);
    ffi::atomic_store_i64(p + 32, 0);
    ffi::atomic_store_i64(p + 40, mc);
    return WorkerPoolControl { ptr: p };
}

fn worker_pool_begin_stop(ctrl: WorkerPoolControl) {
    if ctrl.ptr != 0 {
        ffi::atomic_store_i64(ctrl.ptr + 0, 1);
    }
}

fn worker_pool_is_stopping(ctrl: WorkerPoolControl) -> bool {
    if ctrl.ptr == 0 { return true; }
    return ffi::atomic_load_i64(ctrl.ptr + 0) != 0;
}

fn worker_pool_stats(ctrl: WorkerPoolControl, in_flight_out: i64&, claimed_out: i64&,
                     completed_out: i64&, failed_out: i64&, stopping_out: bool&) {
    if ctrl.ptr == 0 {
        in_flight_out = 0; claimed_out = 0; completed_out = 0; failed_out = 0; stopping_out = true;
        return;
    }
    stopping_out = ffi::atomic_load_i64(ctrl.ptr + 0) != 0;
    in_flight_out = ffi::atomic_load_i64(ctrl.ptr + 8);
    claimed_out = ffi::atomic_load_i64(ctrl.ptr + 16);
    completed_out = ffi::atomic_load_i64(ctrl.ptr + 24);
    failed_out = ffi::atomic_load_i64(ctrl.ptr + 32);
}

fn worker_pool_close(ctrl: WorkerPoolControl&) {
    if ctrl.ptr == 0 { return; }
    let p = ctrl.ptr;
    ctrl.ptr = 0;
    ffi::atomic_store_i64(p + 0, 1);
    ffi::free(p);
}

fn dispose(ctrl: WorkerPoolControl&) {
    worker_pool_close(ctrl);
}

struct WorkerPayloadBuf {
    data: u8[1024] = [0; 1024],
    len: i32 = 0,
}

async fn worker_pool_run_slot_async<Ctx>(db: kboot_orm::Db, ctx: Ctx, lease: JobLeaseGuard,
                                         pbuf: WorkerPayloadBuf, ctrl: WorkerPoolControl) {
    using var g = lease;
    var settled = false;
    defer {
        if !settled && ctrl.ptr != 0 {
            let _ = ffi::atomic_add_i64(ctrl.ptr + 32, 1);
        }
        if ctrl.ptr != 0 {
            let _ = ffi::atomic_add_i64(ctrl.ptr + 8, -1);
        }
    };
    const for <Name, Worker, Meta> in decorated<Job, namespace kboot_jobs> {
        let leaf = job_leaf_name(Name);
        let name_ok = (g.job_name[..g.job_name_len] == Name) || (g.job_name[..g.job_name_len] == leaf);
        let queue_ok = (Meta.queue == "*") || (Meta.queue == g.queue[..g.queue_len]);
        if name_ok && queue_ok {
            let ok = await Worker(db, ctx, g.job_id[..g.job_id_len], pbuf.data[..pbuf.len]);
            if ok {
                let _ = job_lease_complete(g);
                if ctrl.ptr != 0 { let _ = ffi::atomic_add_i64(ctrl.ptr + 24, 1); }
                settled = true;
                return;
            } else {
                let _ = job_lease_fail(g, "async_job_returned_false", 100);
                if ctrl.ptr != 0 { let _ = ffi::atomic_add_i64(ctrl.ptr + 32, 1); }
                settled = true;
                return;
            }
        }
    }
    let _ = job_lease_fail(g, "unregistered_async_job_handler", 100);
    if ctrl.ptr != 0 { let _ = ffi::atomic_add_i64(ctrl.ptr + 32, 1); }
    settled = true;
}

// Run a bounded concurrent `@Job` worker pool over `task_scope()` (`scope.spawn(..., max_concurrency)`).
// Stops claiming immediately when `worker_pool_begin_stop(ctrl)` fires (or `max_jobs` claimed),
// and drains all in-flight jobs to 0 via `scope.join_all()` before returning.
fn run_worker_pool<Ctx>(db: kboot_orm::Db, ctx: Ctx, queue: const u8[:],
                        ctrl: WorkerPoolControl, lease_ms: i64 = 30000,
                        poll_ms: i64 = 5, max_jobs: i64 = 0) -> i64 {
    if ctrl.ptr == 0 { return 0; }
    let max_conc = ffi::atomic_load_i64(ctrl.ptr + 40);
    let eff_poll = if poll_ms > 0 { poll_ms } else { 5 };
    var idle_polls: i64 = 0;

    task_scope() { scope =>
        loop {
            if worker_pool_is_stopping(ctrl) || is_cancelled() { break; }
            let cur_claimed = ffi::atomic_load_i64(ctrl.ptr + 16);
            if max_jobs > 0 && cur_claimed >= max_jobs { break; }

            let in_f = ffi::atomic_load_i64(ctrl.ptr + 8);
            if in_f < max_conc {
                var payload: u8[>..] = [];
                let lease = job_lease_claim_using(db, queue, kboot_ddd::now_ms(), lease_ms, payload);
                if lease.active {
                    idle_polls = 0;
                    var pbuf = WorkerPayloadBuf { .. };
                    queue_copy_fixed(pbuf.data[..], pbuf.len, payload[..]);
                    let _ = ffi::atomic_add_i64(ctrl.ptr + 16, 1);
                    let _ = ffi::atomic_add_i64(ctrl.ptr + 8, 1);
                    let _ = scope.spawn(worker_pool_run_slot_async(db, ctx, lease, pbuf, ctrl), max_conc);
                } else {
                    idle_polls += 1;
                    if (idle_polls % 10) == 0 {
                        let _, _ = reclaim_expired_leases(db, queue, kboot_ddd::now_ms());
                    }
                }
            }

            var steps: i64 = 0;
            while scope.active() > 0 && steps < 8 {
                let _ = scope.step();
                steps += 1;
            }
            if scope.active() > 0 {
                let _ = scope.wait_for(1);
            } else {
                sleep_ms(eff_poll);
            }
        }
        scope.join_all();
    }
    return ffi::atomic_load_i64(ctrl.ptr + 24) + ffi::atomic_load_i64(ctrl.ptr + 32);
}

// Cooperative `async fn` worker pool runner (borrow-free: composable with `tasks::join2` / `tasks::timeout`).
// Honors `worker_pool_begin_stop(ctrl)` & task cancellation and settles every claimed lease before exit.
async fn run_worker_pool_async<Ctx>(db: kboot_orm::Db, ctx: Ctx, queue: u8[..63],
                                    ctrl: WorkerPoolControl, lease_ms: i64 = 30000,
                                    poll_ms: i64 = 5, max_jobs: i64 = 0) -> i64 {
    if ctrl.ptr == 0 { return 0; }
    let eff_poll = if poll_ms > 0 { poll_ms } else { 5 };
    var idle_polls: i64 = 0;

    loop {
        if worker_pool_is_stopping(ctrl) || is_cancelled() { break; }
        let cur_claimed = ffi::atomic_load_i64(ctrl.ptr + 16);
        if max_jobs > 0 && cur_claimed >= max_jobs { break; }

        var payload: u8[>..] = [];
        let lease = job_lease_claim_using(db, queue[..], kboot_ddd::now_ms(), lease_ms, payload);
        if lease.active {
            idle_polls = 0;
            var pbuf = WorkerPayloadBuf { .. };
            queue_copy_fixed(pbuf.data[..], pbuf.len, payload[..]);
            let _ = ffi::atomic_add_i64(ctrl.ptr + 16, 1);
            let _ = ffi::atomic_add_i64(ctrl.ptr + 8, 1);
            await worker_pool_run_slot_async(db, ctx, lease, pbuf, ctrl);
        } else {
            idle_polls += 1;
            if (idle_polls % 10) == 0 {
                let _, _ = reclaim_expired_leases(db, queue[..], kboot_ddd::now_ms());
            }
            let _ = await delay_ms(eff_poll);
        }
    }
    return ffi::atomic_load_i64(ctrl.ptr + 24) + ffi::atomic_load_i64(ctrl.ptr + 32);
}
