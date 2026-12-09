# Piper attachment staging probe (draft, do not deploy)

The draft defaults to attachments disabled. For isolated single-profile staging only, `gateway.shared_thread_attachments_v1: true` explicitly opts in; only YAML boolean true enables it. Startup validates and recovers private storage before advertising the capability and refuses opt-in on recovery errors or multiplexed profiles. Do not enable production, deploy, restart, or merge on the strength of this fixture.

## Disposable fixture startup

Use reviewed, compatible checkouts, a fresh empty scratch directory and synthetic credentials only. The plugin's `tests/e2e_probe.py` creates a separate `HOME` and `HERMES_HOME`, loopback mock model, fake Telegram relay, and an isolated gateway subprocess. Set `SB_E2E_ROOT` to a compatible Second Brain checkout with its Node dependencies installed to exercise its real loopback Vite HTTP server and routes. The Hermes checkout needs its test Python environment, including `pytest` and `websockets` (the normal runtime Python may lack `pytest` because the probe imports a test helper). Do not supply real tokens or point any component at a live service.

Run once without `PIPER_E2E_ENABLE_MEDIA` to verify capability-off rejection, and once with `PIPER_E2E_ENABLE_MEDIA=1` to exercise attachment upload. The harness writes the real opt-in into the disposable gateway's configuration; it does not monkeypatch the capability. Use a different newly created scratch directory for each run. The process owns and terminates its child servers; do not interrupt it without checking for leftover fixture processes.

Example, from the plugin checkout, using the development Python for the Hermes checkout:

```sh
scratch=$(mktemp -d -p "$HOME/.hermes/cache/scratch" attachment-off.XXXXXX)
SB_E2E_ROOT=/path/to/second-brain PYTHONPATH=/path/to/hermes /path/to/hermes-python tests/e2e_probe.py /path/to/hermes "$scratch"
scratch=$(mktemp -d -p "$HOME/.hermes/cache/scratch" attachment-on.XXXXXX)
PIPER_E2E_ENABLE_MEDIA=1 SB_E2E_ROOT=/path/to/second-brain PYTHONPATH=/path/to/hermes /path/to/hermes-python tests/e2e_probe.py /path/to/hermes "$scratch"
```

The enabled fixture tests document and image admission, completion, exact byte retention, replay, changed-byte conflict, invalid requests, and authorization boundaries. It uses a fake model and relay; it does not prove live provider, phone, browser UI, or production upgrade behavior. An earlier successful run used Hermes `4c081f13960a25dc2f7c62bce385d5246b139731` plus local recovery-performance changes subsequently committed as `aa3059877b7ec5a0f25b511bb33f9183a0248007`, plugin `55fdd4a212c8440f19b2e4aefa0450674f697ba2`, and Second Brain `6bf1127eae4123ca9f2981c263c6941e8ab860b0`. Rerun against the exact heads under review; this evidence does not imply other combinations work.

## Remaining risks before production

Legacy shared-cache orphans are outside the new private namespace: private recovery neither traverses nor deletes them, and the isolation and process-death tests verify this. They remain a separate disk-retention issue, not a prerequisite for the new namespace; do not delete shared data without a separate ownership audit. Unreadable staging manifests with payload are retained and count against quota: this avoids destructive guesses but may eventually block uploads and requires operator investigation. Review long-term retention, upgrade/restart and crash recovery, and compatibility with the combined notifications/attachments branch. Require independent security review and explicit production authorization before enabling.
