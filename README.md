<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/readme/banner-dark.webp">
  <img src="docs/readme/banner-light.webp" width="100%" alt="Six commits as pull requests need 12 test runs and 3 rebases. With land the same six land in 2 batched test runs">
</picture>

# land

Stop opening pull requests for your own agents' code. land tests queued commits together on the latest main and pushes the ones that pass.

## Why

- **Pull requests are for review.** When you and your agents commit all day, a pull request for each change means wait for CI, rebase, wait again. land skips all of that.
- **Commits that arrive together are tested together.** Six commits share one test run. When the run fails, land splits the batch, finds the broken commit and sends back only that one. The rest land.
- **Main stays green.** Each commit is tested on top of the exact main that it lands on, and the push fails if main moved in between.
- **It runs on your machine.** One small daemon serves all your repos. Your tests run on your hardware at local speed, with no hosted service.
- **You can prove what landed.** Each landing gets a signed receipt that ties the tested tree to the commit on main.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/readme/flow-dark.webp">
  <source media="(prefers-color-scheme: light)" srcset="docs/readme/flow-light.webp">
  <img src="docs/readme/flow-light.webp" alt="land submit and the queue feed one verify run in landd. A passing batch is signed and pushed. A failing batch is split and the bad commit is rejected." width="100%">
</picture>

`land submit` pushes your commit to a ref in the local bare mirror and wakes `landd` through a Unix socket. `landd` collects submissions for a short coalesce window, merges them in memory with `git merge-tree`, and runs your verify command once in an ephemeral worktree. A bare mirror keeps fetches small, and on Btrfs each verify worktree is an instant subvolume snapshot. When the batch passes, `landd` signs a receipt and pushes. When it fails, `landd` splits the batch, rejects the bad commit and requeues the rest.

## Quick start

You need Rust 1.89 or later, Git and OpenSSH (`ssh-keygen`). Linux with systemd is the main target.

```sh
cargo install --path crates/land-cli

cd your-repo
land init --remote git@github.com:acme/shop.git --verify-cmd "./scripts/test.sh" --install-service

land submit                 # queue HEAD
land status                 # queue metrics and recent submissions
land top                    # all repos, daemon health
land verify-receipt main    # check the signed receipt on trunk
```

```text
$ land wait 2
{"landed_sha":"7c8125433739ee942f1d14a2ee3f7aa4733cb780","reason":"","status":"landed","submission_id":2}
$ land verify-receipt main
{"batch_id":1,"ok":true,"reason":"ok","tree_sha":"022807699b9f41d873bb24aae57d9e2b9bf607d3"}
```

land queues one commit for each submission. When the ref has more than one commit over the branch, `land submit` squashes them into one new commit on their merge base, with the last commit's message or `--message`. It prints the squashed SHA and does not change your branch.

`land init` is safe to run again. It repairs the config, mirror, signing key and daemon registration. When this machine runs `landd` (the registry file `~/.config/land/repos.toml` exists), `land init` and `land submit` add the repo to it. A queue that `landd` does not know never drains. Use `--local-only` to skip this, and `land run` to drain the queue by hand.

`land doctor` exits 1 when it finds a problem: a queue that waits with no batch running, wakes that are not delivered, a land check that runs `bun run` or `npm run` with no install step (verify runs in a fresh worktree), or a `landd` unit that runs a build output from a checkout.

## Compared with other tools

| | Pull request needed | Runs on | Batched verify | Signed landing receipt | Review UI |
|---|---|---|---|---|---|
| **land** | No | Your machine | Yes | Yes | No |
| [GitHub merge queue](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue) | Yes | GitHub | Yes | No | Yes |
| [Mergify](https://docs.mergify.com/merge-queue/) | Yes | Hosted service | Yes | No | Yes |
| [bors-ng](https://github.com/bors-ng/bors-ng) (archived) | Yes | Self-hosted app | Yes | No | Yes |

Use land when people or agents commit straight to trunk and you want each landing tested and signed. Use a pull request queue when code review in a web UI is part of each merge.

## Configure

`land init` writes `.land/config.json`. It also writes absolute paths for the mirror, queue database and signing key. Comments are for this page only.

```jsonc
{
  "remote_url": "git@github.com:acme/shop.git",
  "branch": "main",
  "verify_cmd": "./scripts/test.sh",        // runs once per batch
  "pre_submit_cmd": "./scripts/lint.sh",    // runs in `land submit`
  "pre_submit_adapter": "local",            // "fleet" runs it on another host
  "max_batch": 6,                           // submissions per batch
  "batch_coalesce_seconds": 3.0,            // wait for more submissions
  "burst_coalesce_seconds": 5.0,            // extra wait when queue has >1 item
  "parallel_bisect": false,                 // bisect failing halves in parallel
  "speculative_pipeline": false,            // verify next batch on top of current
  "verify_adapter": "local",                // "local" or "fleet"
  "pre_push_gate": "private",               // "disabled", "private" or "strict_public"
  "environments": {                         // optional post-land deploy targets
    "staging": {
      "auto": true,
      "builder": { "kind": "shell", "cmd": "./scripts/build.sh" },
      "releaser": { "kind": "shell", "cmd": "./scripts/release.sh" },
      "coalesce_seconds": 30.0,             // build only the latest landed SHA
      "max_failures": 3                     // stop after 3 failed deploys in a row
    }
  }
}
```

<details>
<summary><b>Optional adapters</b></summary>

land works with no other tool installed. Each adapter is used only when its binary is on `PATH`.

| Adapter | Used for | When it is absent |
|---|---|---|
| [`fleet`](https://github.com/StefMVP/fleet) | `verify_adapter: "fleet"` runs verify through `fleet job run`. `pre_submit_adapter: "fleet"` runs `pre_submit_cmd` in a fleet checkout of the candidate on a host other than this one, with `{repo}` set to `.`. When a fleet pre-submit fails only because fleet has no free capacity (`no backend admitted job`), `land submit` prints one line and tries again with backoff (5 s, doubling to 60 s) for up to 30 min (`LAND_CAPACITY_WAIT_SECS`). | Verify runs as a local shell command. A fleet pre-submit fails with a clear message |
| [`repo-guard`](https://github.com/StefMVP/repo-guard) | `pre_push_gate` checks the batch before the push | The gate passes with no check |
| `hc` | Optional session-notification CLI that wakes the submitting session when its commit lands or fails. A slow transport call times out cleanly and retries with backoff so a busy session never stalls the queue. | No notification is sent |

</details>

<details>
<summary><b>Deploy and rollback</b></summary>

```sh
land deploy --env staging --build-cmd ./scripts/build.sh --release-cmd ./scripts/release.sh --daemon
land deploys
land rollback --env staging --release-cmd ./scripts/release.sh
```

The deploy worker builds the latest landed SHA and skips older ones. `land rollback` releases the previous succeeded build manifest, with no rebuild.

</details>

<details>
<summary><b>Security and verification</b></summary>

- **Receipts.** Each receipt is an Ed25519 `SSHSIG` signature from `ssh-keygen -Y sign` with namespace `land-receipt-v1`. `land verify-receipt` checks it against the tree. The receipt is stored in `refs/notes/land-receipts` and records the base, commit and tree SHAs.
- **Push.** `git push --atomic --force-with-lease` updates trunk only when it still points at the verified base. Trunk and receipt notes go in one atomic push.
- **Code.** All crates set `unsafe_code = "forbid"`. Clippy denies `unwrap`, `expect` and `panic`. `cargo-deny` checks licenses and advisories.
- **Models.** Two TLA+ models (`proofs/LandQueue.tla` and `proofs/DeployEngine.tla`, 4 safe and unsafe configs) check queue safety, cancel and ref cleanup, and deploy state transitions. Run `scripts/run-tlc-proofs.sh`.
- **Simulation.** `sim.toml` runs 7 seeded `sim-check` scenarios (`lifecycle`, `coalesce`, `deploy`, `pipeline`, `pre-push-gate`, `wake-backoff`, `burst-conflict`) with 8 guard-off mutant patches that the run must catch.
- **Property tests.** `ephyra-labs/` runs coverage-guided property tests against the core state machines.

</details>

## Develop

```sh
cargo test --workspace
cargo clippy --workspace --all-targets
```

## License

[MIT](LICENSE)
