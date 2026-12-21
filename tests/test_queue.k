import std;
import ffi;
import tasks;
import kboot_queue from "..";
import kboot_orm;
import kboot_ddd;

struct PoolTestCtx {
    done_ptr: u64 = 0,
}

@kboot_queue::Job("poolq", 2)
async fn kboot_jobs::pool_work(db: kboot_orm::Db, ctx: PoolTestCtx, job_id: const u8[:], payload: const u8[:]) -> bool {
    let _ = db; let _ = job_id;
    let _ = await delay_ms(5);
    if ctx.done_ptr != 0 {
        let _ = ffi::atomic_add_i64(ctx.done_ptr, 1);
    }
    return find(payload, "fail") < 0;
}

async fn stop_pool_after_delay(ctrl: kboot_queue::WorkerPoolControl, wait_ms: i64) -> bool {
    let _ = await delay_ms(wait_ms);
    kboot_queue::worker_pool_begin_stop(ctrl);
    return true;
}

async fn test_concurrent_worker_pool_drain() -> bool {
    using var db = kboot_orm::db_open_using(":memory:");
    assert(db.handle != 0 && kboot_queue::init_queue_tables(db).is_ok());

    let done_ptr = ffi::alloc(8);
    assert(done_ptr != 0);
    defer ffi::free(done_ptr);
    ffi::atomic_store_i64(done_ptr, 0);

    // Enqueue 5 succeeding jobs + 1 failing job
    for i in 0..5 {
        var jid: u8[>..] = [];
        assert(kboot_queue::enqueue(db, "poolq", "pool_work", "{\"ok\":true}", 0, 2, "", jid).is_ok());
    }
    var bad_id: u8[>..] = [];
    assert(kboot_queue::enqueue(db, "poolq", "pool_work", "{\"fail\":true}", 0, 1, "", bad_id).is_ok());

    // 1. Bounded concurrency=3 `task_scope()` pool drains all 6 jobs cleanly (5 completed + 1 failed, in_flight == 0)
    {
        using var ctrl = kboot_queue::worker_pool_control_open(3);
        let pctx = PoolTestCtx { done_ptr: done_ptr };
        let processed = kboot_queue::run_worker_pool(db, pctx, "poolq", ctrl, 30000, 2, 6);
        var in_f: i64 = 0; var clm: i64 = 0; var cmp: i64 = 0; var fld: i64 = 0; var stp = false;
        kboot_queue::worker_pool_stats(ctrl, in_f, clm, cmp, fld, stp);
        assert(processed == 6 && in_f == 0 && clm == 6 && cmp == 5 && fld == 1);
        assert(ffi::atomic_load_i64(done_ptr) == 6);
    }

    // 2. Graceful stop signal mid-flight: stops claiming new jobs & drains in-flight to 0
    {
        for _ in 0..4 {
            var jid: u8[>..] = [];
            assert(kboot_queue::enqueue(db, "poolq", "pool_work", "{\"ok\":true}", 0, 2, "", jid).is_ok());
        }
        using var ctrl2 = kboot_queue::worker_pool_control_open(2);
        let pctx = PoolTestCtx { done_ptr: done_ptr };
        let processed2, stopped_ok = await tasks::join2(
            kboot_queue::run_worker_pool_async(db, pctx, "poolq", ctrl2, 30000, 2, 0),
            stop_pool_after_delay(ctrl2, 12)
        );
        var in_f: i64 = 0; var clm: i64 = 0; var cmp: i64 = 0; var fld: i64 = 0; var stp = false;
        kboot_queue::worker_pool_stats(ctrl2, in_f, clm, cmp, fld, stp);
        assert(stopped_ok && stp && in_f == 0 && processed2 == clm && clm == cmp + fld);
    }
    return true;
}

@kboot_queue::Job("emails", 3)
async fn send_welcome_email(payload: const u8[:]) -> bool {
    await yield_now();
    return find(payload, "roy@kense.ai") >= 0;
}

@kboot_queue::Scheduled("*/5 * * * *", "sweep_stale_todos")
async fn sweep_job() -> i64 { await yield_now(); return 1; }

@kboot_queue::JobSync("sync_emails", 2)
fn send_welcome_email_sync(payload: const u8[:]) -> bool {
    return find(payload, "roy@kense.ai") >= 0;
}

fn main() {
    var db, e0 = kboot_orm::db_open_sqlite(":memory:");
    assert(!kboot_ddd::is_err(e0));
    defer kboot_orm::db_close(db);
    assert(!kboot_ddd::is_err(kboot_queue::init_queue_tables(db)));

    // 1. Batch + Enqueue + Atomic Claim + Backoff Retry + Complete
    var bid: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::batch_create(db, "welcome-wave", 2, bid)));

    var j1: u8[>..] = [];
    var j2: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::enqueue(db, "emails", "send_welcome_email", "{\"to\":\"roy@kense.ai\"}", 0, 2, bid[..], j1)));
    assert(!kboot_ddd::is_err(kboot_queue::enqueue(db, "webhooks", "deliver_hook", "{\"to\":\"team@kense.ai\"}", 0, 2, bid[..], j2)));

    let now = kboot_ddd::now_ms();
    var claimed = kboot_queue::ClaimedJob { .. };
    var payload: u8[>..] = [];
    let got1, ec1 = kboot_queue::claim_next(db, "emails", now, claimed, payload);
    assert(!kboot_ddd::is_err(ec1) && got1 && claimed.attempts == 1);
    assert(send_welcome_email(payload[..]).join());
    assert(send_welcome_email_sync(payload[..]));

    // Simulate transient failure -> requeued with backoff (not dead yet since max_retries=2)
    let dead1, ef1 = kboot_queue::job_fail(db, claimed, "smtp timeout", 10);
    assert(!kboot_ddd::is_err(ef1) && !dead1);

    // Re-claim after backoff window -> complete
    let got1b, _ = kboot_queue::claim_next(db, "emails", now + 5000, claimed, payload);
    assert(got1b && claimed.attempts == 2);
    assert(!kboot_ddd::is_err(kboot_queue::job_complete(db, claimed)));

    // Claim second job on webhooks queue & fail twice -> moves to dead-letter ('failed')
    let got2, _ = kboot_queue::claim_next(db, "webhooks", now + 5000, claimed, payload);
    assert(got2 && claimed.attempts == 1);
    let dead2a, _ = kboot_queue::job_fail(db, claimed, "bad endpoint", 1);
    assert(!dead2a);
    let got2b, _ = kboot_queue::claim_next(db, "webhooks", now + 10000, claimed, payload);
    assert(got2b && claimed.attempts == 2);
    let dead2b, _ = kboot_queue::job_fail(db, claimed, "still failing", 1);
    assert(dead2b);

    // 2. Cron matching (incl. range+step, wrap-around, Sun=7, reject 6-field) + atomic schedule claim
    assert(kboot_queue::cron_matches("*/15 9-17 * * 1-5", 30, 14, 13, 12, 3));
    assert(!kboot_queue::cron_matches("*/15 9-17 * * 1-5", 31, 14, 13, 12, 3));
    assert(!kboot_queue::cron_matches("*/15 9-17 * * 1-5", 30, 20, 13, 12, 3));
    assert(kboot_queue::cron_matches("0-30/10 22-6 * * 7", 20, 2, 1, 1, 0));
    assert(kboot_queue::cron_matches("0 0 * * 0-7", 0, 0, 1, 1, 3));
    assert(kboot_queue::cron_matches("0 0 * * 0-7", 0, 0, 1, 1, 0));
    assert(!kboot_queue::cron_matches("0 */5 * * * *", 0, 0, 1, 1, 0));

    // 2b. Child chained while parent is already RUNNING must wake on parent completion!
    var p_id: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::enqueue(db, "chainq", "parent_job", "{}", 0, 1, "", p_id)));
    var p_job = kboot_queue::ClaimedJob { .. };
    var p_pay: u8[>..] = [];
    let p_got, _ = kboot_queue::claim_next(db, "chainq", now + 20000, p_job, p_pay);
    assert(p_got && p_job.chain_next_id.len == 0);
    var c_id: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::enqueue_chain_next(db, p_id[..], "chainq", "child_job", "{}", 1, c_id)));
    assert(!kboot_ddd::is_err(kboot_queue::job_complete(db, p_job)));
    var c_job = kboot_queue::ClaimedJob { .. };
    var c_pay: u8[>..] = [];
    let c_got, _ = kboot_queue::claim_next(db, "chainq", now + 25000, c_job, c_pay);
    assert(c_got && c_job.id[..] == c_id[..]);

    // 2c. Dead-letter replay decrements batch failed_jobs instead of double counting
    assert(kboot_queue::job_replay_dead_letter(db, j2[..], now + 30000));
    let got2c, _ = kboot_queue::claim_next(db, "webhooks", now + 30000, claimed, payload);
    assert(got2c && !kboot_ddd::is_err(kboot_queue::job_complete(db, claimed)));

    // 2d. Multi-hop chain A -> B -> C cascade-fails all descendants and restores them on DLQ replay
    var ca: u8[>..] = [];
    var cb_id: u8[>..] = [];
    var cc: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::enqueue(db, "mchain", "step_a", "{}", 0, 1, "", ca)));
    assert(!kboot_ddd::is_err(kboot_queue::enqueue_chain_next(db, ca[..], "mchain", "step_b", "{}", 1, cb_id)));
    assert(!kboot_ddd::is_err(kboot_queue::enqueue_chain_next(db, cb_id[..], "mchain", "step_c", "{}", 1, cc)));
    var mj = kboot_queue::ClaimedJob { .. };
    var mp: u8[>..] = [];
    let got_a, _ = kboot_queue::claim_next(db, "mchain", now + 35000, mj, mp);
    assert(got_a && mj.id[..] == ca[..]);
    let dead_a, efa = kboot_queue::job_fail(db, mj, "boom", 1);
    assert(dead_a && !kboot_ddd::is_err(efa));
    assert(kboot_queue::queue_count_status(db, "mchain", "failed") == 3);
    assert(kboot_queue::queue_count_status(db, "mchain", "waiting_chain") == 0);
    // Pass-3 regression: cascade-failed child B must NOT be replayable directly while parent A is failed!
    assert(!kboot_queue::job_replay_dead_letter(db, cb_id[..], now + 35500));
    assert(kboot_queue::queue_count_status(db, "mchain", "failed") == 3);
    // Replay A -> restores B and C to waiting_chain; complete A -> B -> C sequentially
    assert(kboot_queue::job_replay_dead_letter(db, ca[..], now + 36000));
    assert(kboot_queue::queue_count_status(db, "mchain", "waiting_chain") == 2);
    let got_a2, _ = kboot_queue::claim_next(db, "mchain", now + 36000, mj, mp);
    assert(got_a2 && mj.id[..] == ca[..] && !kboot_ddd::is_err(kboot_queue::job_complete(db, mj)));
    let got_b, _ = kboot_queue::claim_next(db, "mchain", now + 37000, mj, mp);
    assert(got_b && mj.id[..] == cb_id[..] && !kboot_ddd::is_err(kboot_queue::job_complete(db, mj)));
    let got_c, _ = kboot_queue::claim_next(db, "mchain", now + 38000, mj, mp);
    assert(got_c && mj.id[..] == cc[..] && !kboot_ddd::is_err(kboot_queue::job_complete(db, mj)));

    assert(!kboot_ddd::is_err(kboot_queue::schedule_register(db, "sweep_stale_todos", "*/5 * * * *", 300000, 1000)));
    assert(kboot_queue::schedule_claim_due(db, "sweep_stale_todos", 1500, 301500));
    assert(!kboot_queue::schedule_claim_due(db, "sweep_stale_todos", 1600, 301600)); // second replica loses atomic claim!

    // 3. Compile-time @Job / @Scheduled discovery
    var found_job = false;
    const for <N, F, M> in decorated<kboot_queue::Job, namespace ::> {
        if M.queue == "emails" && M.max_retries == 3 { found_job = true; }
    }
    assert(found_job);

    // Pass-4 regressions: strict cron bounds/malformed comma lists, clamp max_retries>=1, reject lease_ms<=0, root job with 'parent_job_failed' reason is replayable
    assert(!kboot_queue::cron_matches("-5/2 * * * *", 1, 0, 1, 1, 0));
    assert(!kboot_queue::cron_matches("100-5 * * * *", 3, 0, 1, 1, 0));
    assert(!kboot_queue::cron_matches("1-5,*/0 * * * *", 3, 0, 1, 1, 0));
    assert(!kboot_queue::cron_matches("* * * * *", 99, 0, 1, 1, 0));
    assert(kboot_queue::cron_matches("0,15,30,45 * * * *", 30, 0, 1, 1, 0));
    var rj0: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::enqueue(db, "p4q", "retry_zero", "{}", 0, 0, "", rj0)));
    var p4_job = kboot_queue::ClaimedJob { .. };
    var p4_pay: u8[>..] = [];
    let _, e_bad_l = kboot_queue::claim_next_with_lease(db, "p4q", now + 40000, 0, p4_job, p4_pay);
    assert(kboot_ddd::is_err(e_bad_l));
    let got_p4, ep4 = kboot_queue::claim_next(db, "p4q", now + 40000, p4_job, p4_pay);
    assert(got_p4 && !kboot_ddd::is_err(ep4) && p4_job.max_retries == 1);
    let dead_p4, _ = kboot_queue::job_fail(db, p4_job, "parent_job_failed", 1);
    assert(dead_p4);
    assert(kboot_queue::job_replay_dead_letter(db, rj0[..], now + 41000));

    // Wave-2 coverage: expired-lease dead-lettering with BOTH batch AND chained child cascade,
    // cron_field_matches direct call, enqueue_unique empty key, and readonly/trigger error rollback paths
    assert(kboot_queue::cron_field_matches("*/15", 30));
    var eq_no_key: u8[>..] = [];
    let cr_nk, e_nk = kboot_queue::enqueue_unique(db, "p4q", "no_key_job", "{}", "", 0, 2, "", eq_no_key);
    assert(cr_nk && !kboot_ddd::is_err(e_nk) && eq_no_key.len > 0);

    var exp_bat: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::batch_create(db, "exp_batch", 1, exp_bat)));
    var exp_parent: u8[>..] = [];
    var exp_child: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::enqueue(db, "expq", "parent_job", "{}", 0, 1, exp_bat[..], exp_parent)));
    assert(!kboot_ddd::is_err(kboot_queue::enqueue_chain_next(db, exp_parent[..], "expq", "child_job", "{}", 1, exp_child)));
    var ej = kboot_queue::ClaimedJob { .. };
    var ep: u8[>..] = [];
    let got_e, ee = kboot_queue::claim_next_with_lease(db, "expq", now + 50000, 1000, ej, ep);
    assert(got_e && !kboot_ddd::is_err(ee) && ej.id[..] == exp_parent[..]);
    // Lease expired and attempts (1) >= max_retries (1) -> dead-letters parent, finishes batch, cascades child!
    let rec_n, e_rec = kboot_queue::reclaim_expired_leases(db, "expq", now + 55000);
    assert(rec_n == 1 && !kboot_ddd::is_err(e_rec));
    assert(kboot_queue::queue_count_status(db, "expq", "failed") == 2);

    // Trigger & readonly SQLite error paths for rollback coverage
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "PRAGMA query_only = ON;")));
    var ro_id: u8[>..] = [];
    assert(kboot_ddd::is_err(kboot_queue::enqueue(db, "roq", "j", "{}", 0, 1, "", ro_id)));
    let _, e_ru = kboot_queue::enqueue_unique(db, "roq", "j", "{}", "uk1", 0, 1, "", ro_id);
    assert(kboot_ddd::is_err(e_ru));
    assert(kboot_ddd::is_err(kboot_queue::batch_create(db, "rob", 1, ro_id)));
    assert(kboot_ddd::is_err(kboot_queue::enqueue_chain_next(db, exp_parent[..], "roq", "c", "{}", 1, ro_id)));
    let _, e_rr = kboot_queue::reclaim_expired_leases(db, "expq", now + 60000);
    assert(kboot_ddd::is_err(e_rr));
    assert(kboot_ddd::is_err(kboot_queue::job_complete(db, ej)));
    let _, e_rf = kboot_queue::job_fail(db, ej, "ro", 10);
    assert(kboot_ddd::is_err(e_rf));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "PRAGMA query_only = OFF;")));

    // Trigger-based mid-transaction rollback tests for queue chain/batch/complete/fail/reclaim
    var tr_bat: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::batch_create(db, "tr_bat", 2, tr_bat)));
    var tr_p: u8[>..] = [];
    var tr_c: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::enqueue(db, "trq", "p", "{}", 0, 1, tr_bat[..], tr_p)));
    assert(!kboot_ddd::is_err(kboot_queue::enqueue_chain_next(db, tr_p[..], "trq", "c", "{}", 1, tr_c)));
    var trj = kboot_queue::ClaimedJob { .. };
    var trp: u8[>..] = [];
    let got_tr, _ = kboot_queue::claim_next_with_lease(db, "trq", now + 70000, 500, trj, trp);
    assert(got_tr);
    // Block batch update -> job_complete, job_fail, reclaim_expired_leases all roll back cleanly
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_bat_upd BEFORE UPDATE ON _kboot_job_batches BEGIN SELECT RAISE(ABORT, 'inj_bat'); END;")));
    assert(kboot_ddd::is_err(kboot_queue::job_complete(db, trj)));
    let _, e_trf = kboot_queue::job_fail(db, trj, "err", 10);
    assert(kboot_ddd::is_err(e_trf));
    let _, e_trr = kboot_queue::reclaim_expired_leases(db, "trq", now + 72000);
    assert(kboot_ddd::is_err(e_trr));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_bat_upd;")));
    // Block child job update -> enqueue_chain_next and job_complete chain-handoff roll back
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_job_upd BEFORE UPDATE ON _kboot_jobs WHEN NEW.status = 'pending' OR NEW.chain_next_id != OLD.chain_next_id BEGIN SELECT RAISE(ABORT, 'inj_jupd'); END;")));
    var tr_c2: u8[>..] = [];
    assert(kboot_ddd::is_err(kboot_queue::enqueue_chain_next(db, tr_c[..], "trq", "c2", "{}", 1, tr_c2)));
    assert(kboot_ddd::is_err(kboot_queue::job_complete(db, trj)));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_job_upd;")));
    // Block child job fail cascade -> job_fail & reclaim roll back
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_job_casc BEFORE UPDATE ON _kboot_jobs WHEN NEW.last_error = 'parent_job_failed' BEGIN SELECT RAISE(ABORT, 'inj_casc'); END;")));
    let _, e_trc = kboot_queue::job_fail(db, trj, "boom", 10);
    assert(kboot_ddd::is_err(e_trc));
    let _, e_trrc = kboot_queue::reclaim_expired_leases(db, "trq", now + 72000);
    assert(kboot_ddd::is_err(e_trrc));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_job_casc;")));

    // Wave-3 push >95%: schedule_register readonly error, job_replay_dead_letter trigger rollback,
    // enqueue_chain_next INSERT trigger rollback, reclaim/fail/complete update triggers
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "PRAGMA query_only = ON;")));
    assert(kboot_ddd::is_err(kboot_queue::schedule_register(db, "ro_sched", "* * * * *", 60000, 1000)));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "PRAGMA query_only = OFF;")));

    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_job_ins BEFORE INSERT ON _kboot_jobs BEGIN SELECT RAISE(ABORT, 'inj_jins'); END;")));
    var tr_ci: u8[>..] = [];
    assert(kboot_ddd::is_err(kboot_queue::enqueue_chain_next(db, tr_c[..], "trq", "ci", "{}", 1, tr_ci)));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_job_ins;")));

    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_job_anyupd BEFORE UPDATE ON _kboot_jobs BEGIN SELECT RAISE(ABORT, 'inj_any'); END;")));
    assert(kboot_ddd::is_err(kboot_queue::job_complete(db, trj)));
    let _, e_af = kboot_queue::job_fail(db, trj, "boom", 10);
    assert(kboot_ddd::is_err(e_af));
    let _, e_ar = kboot_queue::reclaim_expired_leases(db, "trq", now + 72000);
    assert(kboot_ddd::is_err(e_ar));
    assert(!kboot_queue::job_replay_dead_letter(db, exp_parent[..], now + 73000));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_job_anyupd;")));

    // Trigger on batch update during job_replay_dead_letter
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_bat_rep BEFORE UPDATE ON _kboot_job_batches BEGIN SELECT RAISE(ABORT, 'inj_brep'); END;")));
    assert(!kboot_queue::job_replay_dead_letter(db, exp_parent[..], now + 73000));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_bat_rep;")));

    // Trigger on child restore during job_replay_dead_letter
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_child_rep BEFORE UPDATE ON _kboot_jobs WHEN NEW.status = 'waiting_chain' BEGIN SELECT RAISE(ABORT, 'inj_crep'); END;")));
    assert(!kboot_queue::job_replay_dead_letter(db, exp_parent[..], now + 73000));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_child_rep;")));

    // Wave-4 partial-schema scratch DB: missing _kboot_job_batches triggers secondary db_prepare rollbacks cleanly!
    var p_db, _ = kboot_orm::db_open_sqlite(":memory:");
    assert(!kboot_ddd::is_err(kboot_queue::init_queue_tables(p_db)));
    var pb_id: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::batch_create(p_db, "pb", 1, pb_id)));
    var pj_id: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::enqueue(p_db, "pq", "pjob", "{}", 0, 1, pb_id[..], pj_id)));
    var pjob = kboot_queue::ClaimedJob { .. }; var ppay: u8[>..] = [];
    let pgot, _ = kboot_queue::claim_next_with_lease(p_db, "pq", now + 100000, 100, pjob, ppay);
    assert(pgot);
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(p_db, "DROP TABLE _kboot_job_batches;")));
    assert(kboot_ddd::is_err(kboot_queue::job_complete(p_db, pjob)));
    let _, e_pf = kboot_queue::job_fail(p_db, pjob, "err", 10);
    assert(kboot_ddd::is_err(e_pf));
    let _, e_pr = kboot_queue::reclaim_expired_leases(p_db, "pq", now + 105000);
    assert(kboot_ddd::is_err(e_pr));
    kboot_orm::db_close(p_db);

    // Retryable job (max_retries=3) triggers on retryable UPDATE in job_fail & reclaim_expired_leases
    var r2_id: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::enqueue(db, "retryq", "rj", "{}", 0, 3, "", r2_id)));
    var r2j = kboot_queue::ClaimedJob { .. }; var r2p: u8[>..] = [];
    let got_r2, _ = kboot_queue::claim_next_with_lease(db, "retryq", now + 110000, 100, r2j, r2p);
    assert(got_r2);
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_retry_upd BEFORE UPDATE ON _kboot_jobs WHEN NEW.status = 'pending' BEGIN SELECT RAISE(ABORT, 'inj_ret'); END;")));
    let _, e_rf2 = kboot_queue::job_fail(db, r2j, "temp_err", 100);
    assert(kboot_ddd::is_err(e_rf2));
    let _, e_rr2 = kboot_queue::reclaim_expired_leases(db, "retryq", now + 115000);
    assert(kboot_ddd::is_err(e_rr2));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_retry_upd;")));

    // Final push >=95%: chain depth >64 (L172-173), invalid chain parent (L210-211), ghost job complete/fail (L467-469, L561-563), stale retryable fail (L597-598)
    var cur_p: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_queue::enqueue(db, "deepq", "hop0", "{}", 0, 1, "", cur_p)));
    for _ in 63 {
        var nxt: u8[>..] = [];
        assert(!kboot_ddd::is_err(kboot_queue::enqueue_chain_next(db, cur_p[..], "deepq", "hop", "{}", 1, nxt)));
        cur_p.clear();
        cur_p.append(nxt[..]);
    }
    var too_deep: u8[>..] = [];
    assert(kboot_ddd::is_err(kboot_queue::enqueue_chain_next(db, cur_p[..], "deepq", "hop65", "{}", 1, too_deep)));
    assert(kboot_ddd::is_err(kboot_queue::enqueue_chain_next(db, "job_missing_parent_999", "deepq", "x", "{}", 1, too_deep)));
    let ghost_j = kboot_queue::ClaimedJob { id: "job_ghost_999", lease_epoch: 1, attempts: 1, max_retries: 3, .. };
    assert(kboot_ddd::is_err(kboot_queue::job_complete(db, ghost_j)));
    let _, e_gf = kboot_queue::job_fail(db, ghost_j, "err", 10);
    assert(kboot_ddd::is_err(e_gf));
    var stale_r2 = r2j;
    stale_r2.lease_epoch = 999;
    let _, e_sf2 = kboot_queue::job_fail(db, stale_r2, "stale", 10);
    assert(kboot_ddd::is_err(e_sf2));

    // Closed/dropped-table DB error paths
    var bad_db, _ = kboot_orm::db_open_sqlite(":memory:");
    let _, e_nc = kboot_queue::claim_next(bad_db, "q", now, ej, ep);
    assert(kboot_ddd::is_err(e_nc));
    let _, e_nr = kboot_queue::reclaim_expired_leases(bad_db, "q", now);
    assert(kboot_ddd::is_err(e_nr));
    assert(kboot_ddd::is_err(kboot_queue::job_complete(bad_db, ej)));
    let _, e_nf = kboot_queue::job_fail(bad_db, ej, "x", 10);
    assert(kboot_ddd::is_err(e_nf));
    assert(!kboot_queue::job_replay_dead_letter(bad_db, "x", now));
    kboot_orm::db_close(bad_db);

    // Fluent UFCS ClaimedJob.complete() & ClaimedJob.fail()
    var fq_id1: u8[>..] = [];
    var fq_id2: u8[>..] = [];
    assert(kboot_queue::enqueue(db, "flq", "job_ok", "{}", 0, 2, "", fq_id1).is_ok());
    assert(kboot_queue::enqueue(db, "flq", "job_err", "{}", 0, 2, "", fq_id2).is_ok());
    var fj1 = kboot_queue::ClaimedJob { .. }; var fp1: u8[>..] = [];
    let got_f1, _ = kboot_queue::claim_next(db, "flq", now + 200000, fj1, fp1);
    assert(got_f1 && fj1.complete(db).is_ok());
    var fj2 = kboot_queue::ClaimedJob { .. }; var fp2: u8[>..] = [];
    let got_f2, _ = kboot_queue::claim_next(db, "flq", now + 200000, fj2, fp2);
    let dlq_f2, ef2 = fj2.fail(db, "transient", 10);
    assert(got_f2 && !dlq_f2 && ef2.is_ok());

    assert(test_concurrent_worker_pool_drain().join());

    print("kboot_queue tests passed");
}
