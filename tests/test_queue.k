import std;
import kboot_queue from "..";
import kboot_orm;
import kboot_ddd;

@kboot_queue::Job("emails", 3)
fn send_welcome_email(payload: const u8[:]) -> bool {
    return find(payload, "roy@kense.ai") >= 0;
}

@kboot_queue::Scheduled("*/5 * * * *", "sweep_stale_todos")
fn sweep_job() -> i64 { return 1; }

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
    assert(send_welcome_email(payload[..]));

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

    // 2. Cron matching + atomic schedule claim
    assert(kboot_queue::cron_matches("*/15 9-17 * * 1-5", 30, 14, 13, 12, 3));
    assert(!kboot_queue::cron_matches("*/15 9-17 * * 1-5", 31, 14, 13, 12, 3));
    assert(!kboot_queue::cron_matches("*/15 9-17 * * 1-5", 30, 20, 13, 12, 3));

    assert(!kboot_ddd::is_err(kboot_queue::schedule_register(db, "sweep_stale_todos", "*/5 * * * *", 300000, 1000)));
    assert(kboot_queue::schedule_claim_due(db, "sweep_stale_todos", 1500, 301500));
    assert(!kboot_queue::schedule_claim_due(db, "sweep_stale_todos", 1600, 301600)); // second replica loses atomic claim!

    // 3. Compile-time @Job / @Scheduled discovery
    var found_job = false;
    const for <N, F, M> in decorated<kboot_queue::Job, namespace ::> {
        if M.queue == "emails" && M.max_retries == 3 { found_job = true; }
    }
    assert(found_job);

    print("kboot_queue tests passed");
}
