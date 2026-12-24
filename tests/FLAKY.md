# Known flaky tests

Every new flake gets an issue. No automatic retries: a test that fails once is a race in the
test or in oxid, and a retry hides it. Fix it by waiting on something the test can observe (a
line on stdout, a lock row, a request the collector received), not on a fixed sleep.

The weekly loop job runs each test below 50 times on Linux and Windows and reports the
failures per test.

| Test | First seen | Root cause | Fix |
| --- | --- | --- | --- |
| `cli_regressions_test` `ctrl_c_stops_in_flight_work_releases_locks_and_exits_130` | 2026-12-22, main | The time provider's sleep can be cancelled by the stop before oxid saves the create, so nothing is saved; the test required the create in state. Then a fixed 500 ms wait for the provider processes to exit. | 285ab0b accepts both outcomes; this release polls for the process group to empty (bounded, 10 s) instead of the fixed wait. |
| `state_encryption_test` `test_key_change_keeps_its_lease_sqlite` | 2026-12-24, Windows CI | The lease (12 s) and the slowed batches (3 x 5 s) left too little slack on a slow Windows runner, so the lease lapsed before its renewal. | fbaaacc: larger lease and batch times on Windows, batch time set by the test (`OXID_TEST_BATCH_SECS`). |
| `telemetry_test` `test_otel_zero_queue_size_is_one_warning_and_the_default`, `test_otel_hostile_collectors_never_change_the_run` | 2026-12-23, Linux CI | The OTLP exporter used reqwest's blocking client, built on the SDK's export thread on first use; its start-up handshake with its own runtime thread could hang, so a signal was never sent and the 2 s flush cap reported a timeout. The tests worked around it by rerunning a slow attempt (`unstalled`). | This release: each export runs on a tokio runtime of its own on the export thread, the retry wrapper is gone, and the tests that check what arrives set a debug-only 60 s flush cap (`OXID_TEST_FLUSH_CAP_SECS`) so a busy host cannot cut the flush off. |
| `ephemeral_resource_test` `interrupt_at_the_prompt_closes` | 2026-12-23, Linux CI | Open, owned by #76 (the assert after SIGINT at the prompt). | #76 |
