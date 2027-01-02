# Releasing

## GitHub pre-releases for 3.0.0-rc.0 and 3.0.0-rc.1

These candidates are released on GitHub. Do not push a `v` tag for them. The only npm step for either is the [bootstrap](#u3-checked-bootstrap-from-300-rc1) of the main package, which publishes the released `3.0.0-rc.1` archive. `<version>` below is the candidate's version.

1. Complete the release checks for the candidate commit on `master`. Download the `release-candidate` artifact from the successful **CI push run on that commit**. Pull request builds can contain a temporary merge commit.
2. Check that `integrity.txt` names that commit and `countly-kafkajs-<version>.tgz`. Run `./scripts/sri.sh countly-kafkajs-<version>.tgz` and compare its output with both the receipt and the main package integrity in the pack job log. Stop on any mismatch or missing file. Keep the checked archive intact.
3. After the release owner approves, tag that commit `<version>` and create a GitHub pre-release. Attach the checked `.tgz` and `integrity.txt` and include its integrity in the release notes. Verify the published asset against the recorded value. This tag does not start `release.yml`.

## npm releases

This repository publishes two packages to npm.

| Package | Source | Published |
|---|---|---|
| `@countly/kafkajs` | repository root | on every `v*` tag (`next` for a release candidate, `latest` for a final version) |
| `@countly/opentelemetry-instrumentation-kafkajs` | `otel/` (its own `package.json` and lockfile) | with a final release whose `otel/package.json` version is final and not on npm yet, under `latest`; never by a release candidate, never inside the main tarball |

Pushing a `v*` tag on a commit of `master` or dispatching `.github/workflows/release.yml` on `master` starts the release workflow. The workflow checks the ref (rejecting `workflow_dispatch` on any branch other than `master`), verifies the CI and gate evidence for that exact commit, packs and checks both tarballs and, after a person approves, publishes them to npm with provenance. Nothing publishes without that approval.

Under `workflow_dispatch` on `master`, `verify` derives the target version (`v<package.json version>`) from `master`, checks that tag `v<version>` does not already exist on GitHub and `<version>` does not already exist on npm, and enforces the exact same Rules 1–13 as a `v*` tag push.

### GitHub Releases from 3.1.0 onward

Prefer pushing the protected version tag at the approved commit. After npm succeeds, `github-release` checks out the verified SHA, checks the tag target and publishes the exact `## <version>` changelog section, install command, npm link, SHA-512 integrity, SHA-1 shasum, run URL and comparison with the previous reachable version tag. Only this job has `contents: write`. It has no OIDC permission. An existing release is left untouched. A stable version on npm’s `latest` becomes Latest. Any prerelease suffix or other dist-tag produces a GitHub prerelease and leaves Latest alone.

On dispatch, the job attempts to create the missing tag at the verified SHA. The active [release tags ruleset](https://github.com/Countly/kafkajs/rules/30206992) restricts creation, updates, deletion and non-fast-forward changes for `refs/tags/v*`. Only organization admins and user ID 4216199 bypass it. The workflow token has no bypass. Expect the tag step to stop under this policy, even with write permission.

If GitHub publication fails, **do not rerun npm publication**. Check the registry read-back against the published tarball. The job summary contains the prepared notes. For a missing tag, an authorized owner must create it at the SHA in the error. Cancel any new tag-triggered release run without approving another publish. If the tag points elsewhere, stop and investigate. Rerun only `github-release` in the original run and check the release, tag target and Latest status. No repository settings change is required for this recovery.

Supported brokers: Apache Kafka 4.0–4.4.

Each step below is an action, its expected result, and what to do when it fails.

## The release workflow

```
git push origin v3.0.0   OR   workflow_dispatch on master
        |
        v
  +----------+     +------------+     +-------------------------------+
  |  verify  | --> |    pack    | --> |  publish (main package)       |
  | rules 1-8|     | main .tgz  |     |  environment: npm-release     |
  | and 11-13|     | clean, SRI |     |  -> a person approves         |
  +----------+     +------------+     +-------------------------------+
                         |
                         v
                   +------------+     +-------------------------------+
                   | pack-otel  | --> |  publish-otel (new OTel only) |
                   | otel .tgz  |     |  needs publish and pack-otel  |
                   | guard,smoke|     |  environment: npm-release     |
                   | rules 9-10 |     |  -> a person approves         |
                   +------------+     +-------------------------------+
```

| Job | Does | Stops the release when |
|---|---|---|
| `verify` | Runs `scripts/release/verify.js` on the tag (rules below). Outputs the version, dist-tag, commit, OTel version and `publish_otel`. | Any rule fails. |
| `pack` | Checks the checkout is the verified commit, runs `npm ci --ignore-scripts`, `npm pack` once and `scripts/assertCleanTarball.sh`, records the tarball's SRI (`sha512-…`) in the job summary and uploads artifact `release-tarball`. | Wrong commit, or the tarball is not clean. |
| `pack-otel` | Every tag. Packs `otel/` once, runs `scripts/assertCleanOtelTarball.sh`, smokes it with `scripts/otelPackSmoke.sh` against the downloaded main tarball (never repacked), runs `verify.js --post-pack` (rules 9 and 10), writes the OTel SRI to the job summary and uploads artifact `otel-tarball`. | Any check fails. |
| `publish` | Waits for approval of `npm-release`. Checks the tarball's name and version and npm 11.5.1 or newer, writes its SRI to the job summary ("Release tarball"), then publishes **that tarball** with `--provenance --ignore-scripts`. | Mismatch, old npm, or the approver rejects it. |
| `github-release` | Runs after `verify` and `publish` on either trigger. | Invalid notes, a missing or mismatched tag, or GitHub API failure. npm publication stands. |
| `publish-otel` | Only when `verify` outputs `publish_otel=true` (below); skipped otherwise, which is not a failure. Waits for approval of `npm-release`. Checks the `otel-tarball` name, version and npm, writes its SRI ("OTel release tarball"), stops if that version is already on npm, then publishes that archive under `latest` with provenance. | Mismatch, old npm, the version already exists, or the approver rejects it. |

The workflow has no npm token. It publishes through trusted publishing (OIDC). The file name `release.yml` is registered at npm for both packages: do not rename it.

### What `verify` checks (exact SHA)

All checks are about the exact commit the tag points at. A run on a branch or a pull request proves the code, not the release.

| Rule | Must hold |
|---|---|
| 1 | The tag is `v` + the `package.json` version, and the version is `X.Y.Z` or `X.Y.Z-pre`. |
| 2 | The tagged commit is on `origin/master`. |
| 3 | `CHANGELOG.md` has a `## <version>` heading (a date or other text may follow after a space). |
| 4 | The newest **push** run on `master` of `ci.yml`, of `gate.yml` and of `decoder-drift.yml` for that commit is `completed/success`. Dispatch and pull-request runs do not count. The drift run compares the decoder rows of that exact commit with the release baseline in `scripts/ci/gate.json`, and must be green on its first attempt: a rerun that went green does not count. |
| 5 | Some `weekly.yml` run for that commit is `completed/success`. |
| 6 | `otel/package.json` names `@countly/opentelemetry-instrumentation-kafkajs` and has a strict semver version. |
| 7 | Its `@countly/kafkajs` peer range includes the tagged version. |
| 8 | On `workflow_dispatch` only: the main version is not on npm yet. |
| 9 | (`pack-otel`) Each tarball holds its package's name and the checkout's version. |
| 10 | (`pack-otel`) The main tarball's SRI equals the one `pack` recorded. |
| 11 | Some `workflow_dispatch` run of `memory-gates.yml` for that commit is green with the full selection and long-window replicates 1, 2 and 3. Every tag, rc or final, needs its own run. |
| 12 | The coverage floors were met by the tagged commit itself. The tagged `.github/workflows/gate.yml` does not set `COVERAGE_RATCHET_UNTIL_GREEN`, and the `gate-evidence-coverage-frozen` artifact of the newest `gate.yml` push run on `master` for that commit holds `coverage-ratchet.json` with `commit` equal to the tag's commit, `testsPassed` true and a verdict that is a pass decided by `thresholds`. A pass decided by the temporary ratchet never counts, so a release refuses while the switch is on. The artifact is kept for 90 days. |
| 13 | No full `gate.yml` dispatch for that commit ended `failure` or `timed_out` (a cancelled run does not count), and the newest one is `completed/success` on its first attempt. A full dispatch has an empty `only` and is named `Exit gate: full`; a dispatch of named checks (`Exit gate: only <ids>`), a push or pull-request run, and a run that went green only after a rerun never count, and a missing run fails. A red full run is a barrier a later green run does not lift: as with the drift run, the failing check is fixed on a new candidate. A full dispatch on a ref with no pull request base (`master`, the integration branch, a tag or a branch without an open pull request) leaves out the decoder rows, which rule 4's drift run judges. |

`verify` also decides whether the run publishes the OTel package. `publish_otel` is `true` when the main and the OTel versions are both final and npm does not hold the `otel/package.json` version yet, and `false` otherwise; this works the same for a tag push and a dispatch. An OTel version therefore goes out once, with the first final release that carries it, and later releases skip it until the version is raised. **A change under `otel/` reaches npm only with a new version in `otel/package.json` and its lockfile.** If npm does not answer the question, `verify` fails.

`verify` reads every page of the run lists (100 runs per page, 10 pages). If page 10 is still full it fails and does not judge a truncated list.

## One-time setup

### The `npm-release` Environment

It has existed since 2026-12-22 with the values below. It must exist **before any `v*` tag is pushed**: a workflow that names a missing Environment creates it with no protection.

| Setting | Value |
|---|---|
| Name | `npm-release` |
| Required reviewers | The release owner |
| Prevent self-reviews | Off |
| Deployment branches and tags | Selected: tag pattern `v*` and branch `master` (branch `master` is required for `workflow_dispatch` releases) |
| Allow administrators to bypass configured protection rules | **Off** |

Read the settings back before the first tag, before each trusted-publisher step and before every release. Expected: the first command shows the reviewer, administrator bypass off and custom branch and tag policies on; the second lists the tag policy `v*` (and branch policy `master` once enabled for `workflow_dispatch` releases). A mismatch stops the step until it is corrected.

```sh
gh api repos/Countly/kafkajs/environments/npm-release
gh api --paginate repos/Countly/kafkajs/environments/npm-release/deployment-branch-policies
```

### Repository settings

| Setting | Expected | Read back |
|---|---|---|
| Secret scanning and push protection | both `enabled` | `gh api repos/Countly/kafkajs --jq .security_and_analysis` |
| Actions default workflow permissions | `read`; Actions cannot create or approve pull requests | `gh api repos/Countly/kafkajs/actions/permissions/workflow` (`default_workflow_permissions: "read"`, `can_approve_pull_request_reviews: false`) |
| Tag ruleset `release tags` | active on `refs/tags/v*`; creating, moving and deleting a tag is restricted to its bypass list (organisation administrators and the release owner) | `gh api repos/Countly/kafkajs/rulesets --jq '.[] \| {id, name, enforcement}'`, then `gh api repos/Countly/kafkajs/rulesets/<id>` |
| Required checks on `master` (ruleset `main`) | `lint`, `unit (22)`, `unit (24)`, `unit (26)`, `pack`, `otel` and `verdict` | the same two commands |
| Private vulnerability reporting | enabled, because `SECURITY.md` links the form | `gh api repos/Countly/kafkajs/private-vulnerability-reporting` (`"enabled": true`) |

A mismatch blocks the release candidate tag until it is corrected in Settings.

### npm account

1. The publisher's npm account can publish to the `@countly` scope. Create the `@countly` organisation if it does not exist.
2. Two-factor authentication is on for that account. A manual bootstrap uses an interactive `npm login`, not an access token: npm does not document that a token limited to a scope may create a new package name. Install the dependencies of the checkout first, so that its own installs finish before you log in. The smoke scripts still install packages while you are logged in, with `--ignore-scripts`. Then log in with a temporary npm config file, so the session never reaches your own `~/.npmrc`:

   ```sh
   export npm_config_userconfig=$(mktemp)
   npm login
   npm whoami               # expected: the publisher's user name
   npm org ls countly       # expected: that user is listed as owner, admin or developer
   ```

   The session lasts two hours, and npm asks for the second factor again at each publish. It can only ask when both stdin and stdout are a terminal, so run the bootstrap scripts in a terminal and do not pipe or redirect them.
3. Right after the last bootstrap publish, end the session, also when a publish failed: `npm logout`, then `rm -f "$npm_config_userconfig"; unset npm_config_userconfig`.

## First npm publish of the main package

npm accepts a trusted publisher only for a package that already exists, so the first version is published by hand. On 2026-12-22 the release owner chose the existing `3.0.0-rc.1` for that bootstrap instead of a new candidate. `3.0.0` is then the first version that `release.yml` publishes.

| Step | Who | Action | Expected | On failure |
|---|---|---|---|---|
| U1 | Release owner | Read back the `npm-release` Environment and the repository settings as above. | The read-back matches. | Correct the settings; read back again. |
| U1b | Release owner | Negative control: push the throwaway tag `v0.0.0-release-check` with an account on the `release tags` bypass list, then delete it: `git push origin --delete v0.0.0-release-check`. | The `release.yml` run shows `verify` failing and no deployment. | Stop. Fix the workflow or Environment before any real tag. |
| U2 | Release owner | Run `npm ci --ignore-scripts --include=dev` in a checkout of the tag `3.0.0-rc.1` for [U3](#u3-checked-bootstrap-from-300-rc1) and both installs of [OT1](#ot1-checked-bootstrap-of-b) in its separate checkout, then log in and confirm npm access to `@countly` as in "npm account". | Access confirmed. | Fix the npm account first. |
| U3 | Release owner | Publish the released `3.0.0-rc.1` archive with the checked bootstrap below. | The registry integrity matches. | Stop at the first failure. |
| U4 | Release owner | Immediately before U5: npmjs.com → `@countly/kafkajs` settings → Trusted Publisher → GitHub Actions. Owner `Countly`, repository `kafkajs`, workflow `release.yml`, environment `npm-release`. **Allowed actions: tick `npm publish`. Leave `npm dist-tag` off.** | Saved. | npm does not check it on save; a wrong value shows as a refused publish in U5. |
| U5 | Release owner | Push `v3.0.0` on the verified commit and approve the `npm-release` deployment. | `publish` is green. | See "When the release run fails". |
| U6 | Anyone | Run "After every CI publish" for that exact package version. | All checks pass. | The release is blocked. |

### U3. Checked bootstrap from 3.0.0-rc.1

This publishes the exact archive of the GitHub pre-release, never a new pack: a rebuilt archive is not the one that was checked. `SRI` is the integrity recorded in that release's notes and `integrity.txt`. npm may assign `latest` on the initial publish even with `--tag next`; `3.0.0` takes `latest` over when it is published.

Before you log in to npm, run `npm ci --ignore-scripts --include=dev` in a checkout of the tag `3.0.0-rc.1`: the smoke test uses its TypeScript compiler, and the package check of a later commit refuses this archive because it still contains the share consumer guide. Save the script outside the checkout, for example as `../u3.sh`, and run `bash ../u3.sh` from the root of the checkout, in a terminal and with `gh` signed in. It stops at the first failure.

```bash
#!/bin/bash
set -euo pipefail
[ -t 0 ] && [ -t 1 ] || { echo "run this in a terminal: npm must ask for the second factor" >&2; exit 1; }
version=3.0.0-rc.1
SRI='sha512-KDfKbEn+X3Mlm+DipVcucrwZtfAZXGHvZ5xuJYKayjQrxuY2hPI4n0g+vpyyTiEVuOhaOdyn91/T5Ot4IdcZXA=='
dir=$(mktemp -d)
gh release download "$version" --repo Countly/kafkajs --dir "$dir"
tgz="$dir/countly-kafkajs-$version.tgz"
test "$(./scripts/sri.sh "$tgz")" = "$SRI"
grep -Fx "sri: $SRI" "$dir/integrity.txt"
grep -Fx "commit: $(git rev-parse "$version^{commit}")" "$dir/integrity.txt"
./scripts/assertCleanTarball.sh "$tgz"
./scripts/packSmoke.sh "$tgz"
npm publish "$tgz" --access public --tag next --ignore-scripts
echo "published $version, integrity $SRI"
```

Then read it back. The first value must equal `SRI`:

```sh
npm view @countly/kafkajs@3.0.0-rc.1 dist.integrity
npm view @countly/kafkajs dist-tags --json
```

If OT1 does not follow at once, log out now. If the integrity read-back fails, allow for registry lag and repeat the read. A persistent mismatch blocks the release. Never overwrite a published version.

Why U4 is late: npm requires a new trusted-publisher configuration to complete its first successful publish within 2 days, and does not check the configuration when you save it. Configurations created after 2026-09-03 allow `npm stage publish` by default, so a direct `npm publish` is refused unless it is ticked.

Tag names:

- The candidates released on GitHub are the tags without `v` (`3.0.0-rc.0`, `3.0.0-rc.1`). They are pushed by hand and `release.yml` does not run for them, so the npm copy of `3.0.0-rc.1` has no provenance.
- Only push a `v*` tag for an approved npm release after trusted publishing is configured.
- Until 3.0.0 is released, `latest` may also point at a release candidate. Install release candidates by exact version.

## The OpenTelemetry package

`F` is the version in `otel/package.json` on the release commit. It does not change between a release candidate and its final release. Every release run packs, guards and smokes the OTel tarball and uploads it as `otel-tarball`, but only a final release whose F is not on npm yet publishes it.

The steps below set the package up for its first publication, F = `0.1.1` with `v3.0.0`. Later versions need none of them: raise the version, release as usual and approve `publish-otel` after `publish`.

| Step | Who | Action | Expected | On failure |
|---|---|---|---|---|
| OT1 | Release owner | **Required:** the package was not on npm yet, and npm accepts a trusted publisher only for a package that exists. Bootstrap `B` = `F-rc.0` (`0.1.1-rc.0`), checked procedure below. | The registry integrity matches. | Stop; nothing more is published until the cause is fixed. |
| OT2 | Release owner | Trusted Publisher for `@countly/opentelemetry-instrumentation-kafkajs`, same values as U4 (`npm publish` ticked, `npm dist-tag` off), right before pushing `v3.0.0`. | Saved. | A wrong value shows as a refused `publish-otel`. |
| OT3 | Release owner | Push `v3.0.0` (release gate box 14). `publish-otel` publishes F with provenance. | `publish-otel` is green. | See "When the release run fails". |

### OT1: checked bootstrap of B

Use a separate clean checkout of the `v3.0.0` commit. The final tag's checkout keeps F; only this bootstrap checkout changes. Before you log in to npm, install its dependencies:

```sh
npm ci --ignore-scripts --include=dev
(cd otel && npm ci --ignore-scripts --include=dev)
```

Save the script outside the checkout, for example as `../ot1.sh`, and run `bash ../ot1.sh` from the root of the checkout, in a terminal. It stops at the first failure; start again from a clean checkout.

```bash
#!/bin/bash
set -euo pipefail
[ -t 0 ] && [ -t 1 ] || { echo "run this in a terminal: npm must ask for the second factor" >&2; exit 1; }
F=0.1.1
B=0.1.1-rc.0
version_of() { node -p 'JSON.parse(require("fs").readFileSync(0, "utf8")).version'; }
test "$(version_of < package.json)" = 3.0.0
test "$(version_of < otel/package.json)" = "$F"
main=$(npm pack --silent)                                        # the main tarball to smoke against
./scripts/assertCleanTarball.sh "$main"
(cd otel && npm version "$B" --no-git-tag-version)               # B, in otel/package.json and its lockfile
otel=$(cd otel && npm pack --silent --pack-destination ..)       # pack once
test "$(tar -xOzf "$otel" package/package.json | version_of)" = "$B"
./scripts/assertCleanOtelTarball.sh "$otel"
./scripts/otelPackSmoke.sh "$otel" "$main"
SRI=$(./scripts/sri.sh "$otel")
echo "$SRI" | tee ../otel-bootstrap.sri                          # record it
npm publish "./$otel" --access public --tag next --ignore-scripts
echo "published $B, integrity $SRI"
```

Then read it back; the two values must be equal:

```sh
cat ../otel-bootstrap.sri
npm view @countly/opentelemetry-instrumentation-kafkajs@0.1.1-rc.0 dist.integrity
```

Log out as in "npm account". B has no provenance and does not replace the final CI publication of F.

## After every CI publish

Run these checks for each name and version published by `release.yml`. This covers the main package on each release and the OTel package at F on each release whose `publish-otel` ran. A manual bootstrap has its own read-back procedure.

Take the `sha512-…` value from that run's `publish` job summary ("Release tarball") or `publish-otel` job summary ("OTel release tarball").

```sh
NAME=@countly/kafkajs          # or @countly/opentelemetry-instrumentation-kafkajs
VERSION=3.1.0                  # or F
REF=refs/heads/master          # or refs/tags/v3.0.0 for a tag-triggered release
SHA='<verified commit SHA>'    # e.g. git rev-parse "v$VERSION^{commit}"
EXPECTED='sha512-<value from the job summary>'

# 1. The registry's integrity equals the job summary.
test "$(npm view "$NAME@$VERSION" dist.integrity)" = "$EXPECTED" && echo "integrity OK"

# 2. The provenance names this repository's release.yml, the ref and its commit, and its subject is the archive.
npm view "$NAME@$VERSION" dist.attestations.url | xargs curl -fsS | EXPECTED="$EXPECTED" REF="$REF" \
  SHA="$SHA" node -e '
const { attestations } = JSON.parse(require("fs").readFileSync(0, "utf8"))
const provenance = attestations.find((a) => a.predicateType === "https://slsa.dev/provenance/v1")
if (!provenance) { console.error("no provenance attestation"); process.exit(1) }
const { subject, predicate } = JSON.parse(Buffer.from(provenance.bundle.dsseEnvelope.payload, "base64"))
const hex = Buffer.from(process.env.EXPECTED.replace(/^sha512-/, ""), "base64").toString("hex")
if (subject.length !== 1 || subject[0].digest.sha512 !== hex) { console.error("provenance subject does not match"); process.exit(1) }
const { workflow } = predicate.buildDefinition.externalParameters
const commit = predicate.buildDefinition.resolvedDependencies[0].digest.gitCommit
if (workflow.repository !== "https://github.com/Countly/kafkajs" || workflow.path !== ".github/workflows/release.yml" ||
    workflow.ref !== process.env.REF || commit !== process.env.SHA) {
  console.error("provenance names another build:", JSON.stringify({ workflow, commit })); process.exit(1)
}
console.log("provenance OK")
'

# 3. npm verifies the signatures and the attestation of the installed copy.
(dir=$(mktemp -d) && cd "$dir" && npm init -y >/dev/null && npm install --ignore-scripts "$NAME@$VERSION" && npm audit signatures)
```

Expected: `integrity OK`, `provenance OK`, and `npm audit signatures` reporting verified registry signatures and verified attestations with no invalid or missing one.

A refusal by npm, a missing provenance, a failed signature or a mismatch blocks the release. The registry can lag a minute or two after a publish: repeat a failed read before you treat it as a mismatch. Then investigate and correct the cause. Do not repack, publish from a directory, fall back to a token or waive the provenance.

Optional after U5 (and after OT3 for the OTel package): in npm, turn on "require two-factor authentication and disallow tokens". Trusted publishing keeps working.

## Release gate

Work top to bottom. Each box has its own evidence; keep the run URLs. **C** is the candidate commit (box 5). Any source, doc or tooling change after C makes a new candidate, and every box from 5 on is done again for it.

- [ ] **1. Alpha work merged and tagged.** Expected: tags `3.0.0-alpha.9e`, `3.0.0-alpha.9f`, `3.0.0-alpha.9g` and `3.0.0-alpha.10` exist on `origin` (`git ls-remote --tags origin '3.0.0-alpha.*'`). Missing: tag the merged commit first.
- [ ] **2. Settings and policy.** The `npm-release` Environment and repository settings read back as in "One-time setup". The release owner confirms both private reporting ways in `SECURITY.md`: `security@count.ly` is read, and the GitHub report form is switched on and its reports are read. Mismatch: correct it before box 5.
- [ ] **3. `QUARANTINE.md` lists no quarantined test**, or the release owner has accepted each listed test in writing.
- [ ] **4. Dependency advisories.** Run the four `npm audit` commands in "Dependency advisories". Expected: no production advisory, and every development advisory is listed in that section. A production advisory blocks the release; a new development one is fixed or documented in that section with its reachability (that change is a new candidate).
- [ ] **5. Candidate commit C on `master`.** Version `3.0.0-rc.N` in `package.json` and both version fields of `package-lock.json`, a `## 3.0.0-rc.N` CHANGELOG heading and the README status text, set before any evidence below. `otel/package.json` keeps F. Check: `node -e "const p=require('./package.json'),l=require('./package-lock.json');process.exit(p.version===l.version&&l.packages[''].version===p.version?0:1)"` exits 0.
- [ ] **6. CI on C.** The `ci.yml`, `gate.yml` and `decoder-drift.yml` push runs on `master` for C are green (Kafka 4.4.0 included), and `weekly.yml` dispatched on `master` at C is green (`gh workflow run weekly.yml --ref master`). A full gate dispatched on `master` at C (`gh workflow run gate.yml --ref master -f only=`) is green on its first attempt (rule 13), and no attempt of any full gate run on C ended red: a red full run is never rerun and a later green run does not lift it. If `master` has moved past C, dispatch on a branch that points at C instead. The `decoder-release-drift` job compares C with the release baseline; read its job summary: it names the role and both commits, lists the rows accepted as host noise, each with its reason, and shows every round of a partition that was measured three times because its first round was not clean; that repeat is part of the one run. The array rows judge steady decoding only: a slower startup fails nothing. The summary and the log show the startup of each array row in both versions, and the difference between the two baseline copies, which is noise; read whether the candidate's figure stands out from it. A red drift run is not rerun until green, and the verifier rejects a drift run whose latest attempt is not its first: it is fixed on a new candidate, or accepted only by a recorded decision that moves the baseline. Red: fix on a new candidate; a runner or network failure of the `ci.yml` or `gate.yml` push run is rerun once (see "When the release run fails"), but a failed drift run or a red full gate run needs a new candidate.
- [ ] **7. Memory gates on C.** While `master` is at C: `gh workflow run memory-gates.yml --ref master` (no `only`, `replicates` 3). Expected: `memory-gates-verdict` green with long-window replicates 1, 2 and 3 (rule 11). A partial selection or fewer replicates never counts. Red: investigate the failing job; a product fix is a new candidate.
- [ ] **8. Benchmark report on C.** `gh workflow run bench.yml --ref master`, then read `bench-report.md` (artifact or job summary). No threshold gates the release: read every row, each `error`, `invalid` or `omitted` row with its reason, and the adaptive partitioner rows (`stickyBalance-*`), then the release owner decides. A regression the owner will not accept is fixed on a new candidate.
- [ ] **9. Mutation report on C.** `gh workflow run mutants.yml --ref master -f ref=<C>`, then read `mutation-report.md` (artifact `mutation-report` or job summary). It gates nothing by itself. Expected: the live mutants ran with guard evidence (not `invalid` or `not-run`), or the release owner accepted their exclusion in writing; the owner reads every survivor (see [Testing](https://github.com/Countly/kafkajs/blob/master/docs/Testing.md#mutation-report)) and decides.
- [ ] **10. Final 12-hour soak on C** on the release owner's own machine or a dedicated machine provisioned for the run ("Final soak" below). Expected: core report `ACCEPTED`, all seven rows PASS. Anything else: triage as the runbook says; a product fix is a new candidate.
- [ ] **11. Publish the candidate.** For `3.0.0-rc.0` and `3.0.0-rc.1`, follow the GitHub pre-release steps above. For an approved npm candidate, follow the applicable npm procedure and verify the registry read-back.
- [ ] **12. Countly canary.** For `3.0.0-rc.0` and `3.0.0-rc.1`, install the checked GitHub package and pin the instrumentation from the same source commit. For a candidate published by `release.yml`, install the exact registry version and use the `otel-tarball` artifact from that run. Before it starts, record the rollback pin (the previous client and instrumentation versions and the set of workarounds in use) and the stop conditions. Record both installed versions and integrities. Verify that `plugins/kafka` passes. If a stop condition is met, roll back to the pin and fix on a new candidate.
- [ ] **13. Release commit.** Only the version, the lockfile and the CHANGELOG heading (`## 3.0.0 — <date>`) differ from the canaried rc (`git diff --stat 3.0.0-rc.N..HEAD` for a GitHub-only candidate or `git diff --stat v3.0.0-rc.N..HEAD` for a candidate published by the npm workflow). On that exact SHA: `ci.yml`, `gate.yml` and `decoder-drift.yml` push runs, a dispatched `weekly.yml`, a full `memory-gates.yml` dispatch and a full `gate.yml` dispatch on its first attempt are green (rules 4, 5, 11 and 13 need each for the tagged commit), and the `gate.yml` push run's coverage-frozen check passed on the coverage floors, not on the temporary ratchet (rule 12). Anything else changed: cut a new rc and repeat from box 5.
- [ ] **14. The release owner says go.** U3 and OT1, then U4 and OT2. Push `v3.0.0` and approve both deployments (`publish`, then `publish-otel`). Run "After every CI publish" for `@countly/kafkajs@3.0.0` and for the OTel package at F. Expected: all checks OK and `latest` is 3.0.0 for the main package and F for the OTel package (`npm view <name> dist-tags --json`). Publication of both packages is complete only after these read-backs; the bootstraps and the rc runs never close it.

After both packages are published and read back:

1. Create the GitHub release for `v3.0.0` from the prepared release text and mark it as the latest release. That text is the CHANGELOG section with full links to the files at the tag and issue numbers that name their repository. Do not paste the section itself: its links and issue numbers work only inside the repository.
2. Edit the notes of the `3.0.0-rc.1` pre-release: its archive is now also on npm. Remove the sentence that says there is no npm registry release.
3. Decide what `next` points at. It stays on `3.0.0-rc.1` (and `0.1.1-rc.0` for the OTel package), older than `latest`, until someone moves it by hand with `npm dist-tag`.

### Waivers for 3.0.0

The release owner waived two boxes for 3.0.0 on 2026-12-22. Both waivers are for this release only.

| Box | Waived | Reason |
|---|---|---|
| 10 | No new 12-hour soak on the release commit. | The release owner ruled out another long soak for 3.0.0. The 12-hour runs were made on `3.0.0-rc.0` and `3.0.0-rc.1`. The client code changed after them (see the list below), so no 12-hour run covers the changed code. |
| 13 | The release commit may differ from `3.0.0-rc.1` in more than the version, the lockfile and the CHANGELOG heading, without a new candidate. | The client changes since `3.0.0-rc.1` are the ones listed below. The other changes are tests, scripts, workflows and documentation. |

Client changes since `3.0.0-rc.1`:

- The search for a broker to ask for metadata passes over a broker that does not answer ([#350](https://github.com/Countly/kafkajs/pull/350)).
- A producer keeps sending while one of its partitions has no leader.
- A producer lets go of finished sends and their records.
- The client no longer writes to the `sasl` object, and reads its values once per login.
- `admin.listTopics()`, `describeCluster()` and `fetchTopicMetadata()` without topics recover after all brokers were replaced.
- After a topic was deleted and created again, a consumer resets only the partitions it holds and has already read from. Any other partition starts from the group's committed offset.
- `commitOffsetsIfNecessary(uncommittedOffsets())` in `eachBatch` commits the offsets again.
- `consumer.pause()` and `consumer.resume()` no longer throw in work that a handler of an ended run left behind.
- `kafka.shareConsumer()`, its types and its error class are no longer part of the package.

The evidence for these changes is their review, the tests that came with them, runs against multi-broker Kafka clusters, CI, and the six runs that box 13 lists.

The other requirements of box 13 stay: every run it lists must be green on the exact release commit.

Useful read-only commands:

```sh
# Runs for a commit
gh run list --commit "$(git rev-parse HEAD)" --limit 100 --json workflowName,event,status,conclusion,attempt

# dist-tags on the registry
npm view @countly/kafkajs dist-tags --json
```

### Release commit rules

- The version is set in `package.json` and in the lockfile (`npm version <version> --no-git-tag-version`).
- After a release, the first change on the integration branch moves `decoderReleaseBaseline` in `scripts/ci/gate.json` to the released tag's commit, and only when that commit's `decoder-drift.yml` push run was green. The baseline never moves to a branch tip.
- `CHANGELOG.md` has a `## <version>` heading for it. `verify` rule 3 fails without one.
- Between the canaried rc and the release commit, nothing else changes, `otel/package.json` included. If something else must change, cut a new rc and canary it again. For 3.0.0, see [the waivers](#waivers-for-300).

## Full gate on the integration branch

Pushes and draft pull requests run only part of the exit gate, so the whole gate also runs on the integration branch, which is now `master`:

- **Nightly.** `nightly-gate.yml` reads the integration branch head (`INTEGRATION_BRANCH` in that file, the one place it is set) and dispatches `gate.yml` there with an empty `only`, unless that commit already has a full run that is still going, passed on its first attempt or ended red. A red commit is not dispatched again: it is fixed on a new commit. Start it by hand with `gh workflow run nightly-gate.yml`. GitHub starts its `schedule` and `workflow_run` events only from the copy on the default branch, so it runs only once the file is on `master`, and GitHub disables a schedule in a public repository after 60 days without activity. Rule 13 does not depend on it: a release with no full run on its commit fails.
- **Red.** When a full gate run on the integration branch ends red, the same workflow opens one issue labelled `nightly-gate`, or comments on the open one. A full run that passes on its first attempt closes it, unless that commit also has a red full run, so the issue stays open until a newer commit is green. A red nightly blocks the release, a phase tag and the merge to `master`, not pull request merges. A gate run that the nightly dispatched with `GITHUB_TOKEN` does not start the issue workflow (seen on two runs in December 2026), so a red nightly opens no issue: read the nightly gate run itself. A full gate run dispatched by a person does start it. The nightly dispatch and rule 13 are not affected.
- **Before an rc, a phase tag and the integration branch's merge to `master`.** A full gate run on the exact commit, green on its first attempt and with no red full run on that commit, is required, as rule 13 checks for the release tag. Check it with `gh run list --workflow gate.yml --commit <sha> --event workflow_dispatch --json displayTitle,conclusion,attempt` (expect `Exit gate: full`, `success`, attempt 1, and no `failure` or `timed_out` row; for a row with an attempt above 1, read each earlier attempt with `gh api repos/<owner>/<repo>/actions/runs/<run id>/attempts/<n> --jq .conclusion`).

## Flaky tests

A test that fails and then passes on a rerun of the same SHA is either fixed or quarantined with an entry in `QUARANTINE.md` before the next merge to `master`. The release gate (box 3) needs that file to list no quarantined test, or each one accepted.

A test that needs a missing broker feature on 4.0.2 is skipped only with capture evidence; a product bug is fixed.

## When the release run fails

| Situation | What to do |
|---|---|
| `verify` fails | Read the rule number in the log. Rules 4, 5 or 11 usually mean a missing or red run for that SHA: get it green (rerun the push run, dispatch `weekly.yml` or `memory-gates.yml`), then rerun the failed `release.yml` run. A red `decoder-release-drift` verdict is never rerun until green (box 6), and the verifier rejects a rerun drift run. Rule 13 means the commit has no full gate dispatch, or its newest one is not a first-attempt green, or any attempt of any full dispatch on it ended `failure` or `timed_out`, an earlier attempt of a run rerun to green included: never rerun a red full run, because a rerun is attempt 2, the verifier reads the earlier attempts and a later green run does not lift the red one. Fix the failing check in a new commit, merge it, dispatch the full gate again on `master` (`gh workflow run gate.yml --ref master -f only=`) once it is green, then tag that commit. Rule 12 means the commit did not meet the coverage floors on its own, or `gate.yml` still sets `COVERAGE_RATCHET_UNTIL_GREEN` (both need a new commit, so a new tag), or the evidence expired after 90 days (GitHub reruns a run only within 30 days, so this needs a new commit and a new tag). Rules 1 to 3, 6 and 7 need a new commit, so a new tag. Rule 8 means the main version is already on npm: do not publish it again; a new release needs a new version. |
| `pack` or `pack-otel` fails a check | The tarball is wrong: fix the cause on a new candidate. Never publish a tarball that failed a check. |
| The run fails for a reason outside the code (a runner or network problem) | Rerun the failed jobs of that run. Telemetry inputs are fetched from two pinned sources with retries and a cache; nothing is downloaded by hand. Re-pushing an unchanged tag triggers nothing. |
| `publish` or `publish-otel` is rejected at approval | The release owner starts it again with "Re-run failed jobs" on the same run. |
| npm refuses the publish in `publish` or `publish-otel` (wrong, missing or expired trusted publisher, or `npm publish` not ticked) | Nothing was published by that job. A saved trusted publisher cannot be edited: delete it on npmjs.com and create it again with the values of U4. Then "Re-run failed jobs" on the same run. A new configuration must complete its first publish within 2 days, for both packages. |
| `publish` succeeded, `publish-otel` failed before F reached npm | Correct the cause, then "Re-run failed jobs" on the same run, which reuses the same `otel-tarball` artifact. |
| `publish-otel` stops because the OTel version is already on npm (it appeared after `verify`, or an earlier attempt published it) | Stop rerunning publication. Run "After every CI publish" for both packages and record the run and attempt that published F. An existing version or a failed job proves neither success nor a need to publish again. A missing or mismatched check keeps the release blocked. Do not repack, publish F by hand, fall back to a token or re-push the tag. |
| Provenance or integrity check fails | See "After every CI publish". The release is blocked. |
| A check fails after the release tag was pushed, the fix needs a new commit, and nothing of this release is on npm | Set the tag again on the new commit, as described in "Set the tag again before a publish". |

### Set the tag again before a publish

This is allowed only while neither package of the release is on npm. For `v3.0.0`:

1. Check that neither version is on npm. Both commands must print `404`. If one prints `200`, stop: the tag stays where it is. Any other answer also stops you until the registry answers again.

   ```sh
   curl -sS -o /dev/null -w '%{http_code}\n' 'https://registry.npmjs.org/@countly%2fkafkajs/3.0.0'
   curl -sS -o /dev/null -w '%{http_code}\n' 'https://registry.npmjs.org/@countly%2fopentelemetry-instrumentation-kafkajs/<F>'
   ```

2. End the `release.yml` run of the old tag, so that it can publish nothing later. If it is not completed yet, cancel it with `gh run cancel <run id>`, which returns before the run has ended. Repeat the command below until it prints `completed`. If `publish` or `publish-otel` shows `success`, stop: the tag stays where it is. Otherwise repeat step 1. If one of these two jobs had started, wait a few minutes first, because the registry can lag. Never approve or rerun this run again.

   ```sh
   gh run view <run id> --json status,jobs --jq '.status, (.jobs[] | "\(.name): \(.conclusion)")'
   ```

3. Delete the tag: `git push origin --delete v3.0.0`, then `git tag -d v3.0.0`. Only someone on the bypass list of the `release tags` ruleset can do this (organisation administrators and the release owner).
4. Fix the cause in a new commit on `master`. As for any other change, the release gate decides whether it needs a new release candidate. Every run that box 13 lists must be green on that exact commit. The rules above for red runs stay: a red full gate run or a red drift run is not rerun until green.
5. Set the tag on that commit and push it. This starts a new `release.yml` run.

A tag is never moved or deleted after a publish, also when only one of the two packages was published. If a published version is wrong, publish a new version.

## Dependency advisories

On 2026-12-19, all four audits reported zero vulnerabilities across production and development dependencies in both lockfiles.

The `audit` check of `gate.yml` and the `audit` job of `weekly.yml` (`scripts/ci/audit.sh`) fail on a high or critical production advisory in either lockfile and only print development advisories; Dependabot (`.github/dependabot.yml`) opens weekly update pull requests for both packages and the workflows. They do not replace the manual check below, which stays as the second gate and also covers lower severities.

Before a release candidate, run `npm audit --package-lock-only` and `npm audit --package-lock-only --omit=dev` at the root and in `otel/`. A production advisory blocks the release. A new development advisory is fixed by a lockfile refresh or a scoped override when a compatible release exists, or documented under Dependency advisories with the affected package, reachability and reason for deferral.

## Benchmarks

`bench.yml` is a manual workflow. It runs the rows of `scripts/benchmarks/manifest.json` on Kafka 4.4.0 for the packed fork and, through the public API, for kafkajs 2.2.4. It has no thresholds. Start it with `gh workflow run bench.yml --ref master`, then read `bench-report.md` from the run's artifacts (`bench-report`) or its job summary. A benchmark that fails shows as an error row; the report is uploaded either way.

**Published figures** come only from Node.js 26.x. For every run collected from now on, each client process must record its full Node.js version in its own result. Check it in every trial, and follow "Published figures" in `scripts/benchmarks/peers/README.md` in the checkout being released. The npm package does not contain that file, so the [3.2.0 rules](https://github.com/Countly/kafkajs/blob/1d0180542417b9e8bebe96a7ed5a5a6d2e2c04b1/scripts/benchmarks/peers/README.md#published-figures) are linked for its readers. The comparison in `bench.yml` runs on Node.js 24, so use its report for diagnostics and the release decision, not as a source of published figures.

## Final soak

The acceptance run is 12 hours from the readiness barrier, on C, on the release owner's own machine or a dedicated machine provisioned for the run (for example a dedicated cloud node); either way it must meet the same quiet-host floors. The verdict is the core checker's report (`scripts/evidence/finalSoakCore.js`): seven rows K1 to K7 and one `CORE VERDICT` line. A smoke or a rehearsal is never `ACCEPTED`; `NOT ACCEPTED` with no FAIL row is its expected verdict. [The final soak runbook](https://github.com/Countly/kafkajs/blob/master/docs/FinalSoakRunbook.md) describes the dumps, the checker, what each row proves and how to triage a heap (K5) FAIL.

A 12-hour run cannot show what a 24-hour run could: a defect whose first evidence appears after hour 12 (a leak or a lost, duplicated or late record that starts only then) goes unseen.

Each run of `bash scripts/soak/finalSoakNode.sh <C> <smoke|rehearsal|acceptance>` writes `<artifact>.tar.gz`, the receipt `<artifact>.runbook.json`, the log `<artifact>.runbook.log` and the core report `<artifact>.core.txt`; once the driver stage has run it also writes `<artifact>.summary.json`. The receipt is rewritten before every stage after the driver with that stage as `pendingStage`, so a hung stage still leaves the driver's status and the stage on record.

**K5, the heap row.** Every subject process writes a heap snapshot after each hourly quiet boundary, so an acceptance run gives each process 12 boundaries (h00 to h11); the endpoint compares the medians of the last three and the first three. K5 judges every live heap byte of those snapshots except V8 compiled code, against an endpoint bound and a slope bound. On an acceptance run the endpoint bound is 898,779 bytes: the matrix's 2 MiB (2,097,152 bytes) set for the 21 hours between the endpoint medians of a 24-hour run, scaled to the 9 hours of a 12-hour run, so the same steady growth per hour (about 100 KB) still fails; a rehearsal keeps the 2 MiB in bytes. Whole-process `heapUsed` is printed as information only. A missing, late or unconfirmed snapshot makes K5 INCONCLUSIVE, never PASS. The seed process leaks on purpose: its judged heap must exceed 2 MiB in the same run, or K5 is INCONCLUSIVE.

**Before.**

1. Dispatch the `Final soak smoke (diagnostic)` workflow with `mode: rehearsal` on C. Expected core report: K1 to K4, K6 and K7 PASS, K5 judged on three boundaries, `NOT ACCEPTED`. A K5 FAIL is triaged as the runbook says before the acceptance run.
2. Prepare the machine: a clean separate checkout at the full SHA of C; Linux with bash 5; Node 22, 24 or 26; a JDK 17 or later with `javac` and `jar` on `PATH`; Docker Compose; the Kafka 4.4.0 image; a free `kafkajs` Compose project and ports 19092/19095/19098 (the runbook stops and restarts brokers and removes the project's volumes); the pinned reporter inputs (`TF1_CACHE=<dir> bash scripts/e2e/telemetry/fetch.sh`, which verifies every file's SHA-256; then set `TELEMETRY_JAVA_CACHE=<dir>`).
3. Disk: set `FINAL_SOAK_ARTIFACTS` outside the checkout on a volume with at least 200 GiB free (the preflight floor). The stream can reach about 15 GiB (an estimate made for 24 hours; a 12-hour run writes about half), raw share wire about 2 GiB and the heap snapshots about 3 to 5 GB (the run's disk monitor keeps 16 GiB free for them); keep room for the tarball and copies.
4. Pause all other workloads for the whole run. The preflight's quiet-host check ignores only the processes inside this run's own broker containers; any other `java`, Kafka or test process fails it. Run it in the host's pid namespace: the check passes only when the process census sees all three broker container roots (the pid Docker reports, confirmed by its cgroup), and otherwise fails with "the process census cannot see the host", recorded under `censusView` in `preflight.json`. Leave `FINAL_SOAK_DIAGNOSTIC` unset (acceptance refuses it). `FINAL_SOAK_COMPANIONS` only archives companion files; the checker does not judge them.
5. Run `bash scripts/soak/finalSoakNode.sh <C> smoke` in a persistent terminal. Expected: preflight confirms the exact SHA and clean checkout, the image digests, three brokers, finalized `share.version`, the share group reset read-back, the reporter and decoded telemetry preflight, and the host floors (at least 12 GiB available memory, 200 GiB free disk, one-minute load at most 3); core report K1 to K4, K6 and K7 PASS, K5 INCONCLUSIVE (one boundary), `NOT ACCEPTED`. A preflight failure names the floor: fix the machine and run the smoke again.
6. Run the same command with `acceptance`. A run whose expected offers exceed 80% of `traffic.maxOffers` refuses to start.

**During.** Keep the runbook alive through cleanup and archiving. `<artifact>/heartbeat` is rewritten every 60 s as `<time> stream-bytes=<n> unchanged-s=<s>`: a growing stream is progress, a rising `unchanged-s` is a stall. The runbook stops the driver itself (TERM, then KILL after 60 s, named in `<artifact>.watchdog`) past its limit (about 13 h; `node scripts/soak/finalSoak.js --driver-limit --mode acceptance --out <dir>` prints it) or after 15 minutes with no stream byte. Watch available memory (4 GiB abort floor), the disk reserve and the client log summaries. If the run stalls, keep the log and partial files and let the watchdog end it; the run is then not acceptance evidence.

**After.**

1. Expected log line: `core checker verdict: ACCEPTED (exit status 0), report <file>`. Expected receipt: no `failedStage`, exit status 0; no `<artifact>/incomplete.json` and no `<artifact>.watchdog`.
2. Replay from the checkout of C: `node scripts/evidence/finalSoakCore.js <artifact dir>`. Expected: the header's tree SHA is C, all seven rows PASS, `ACCEPTED`, exit status 0.
3. Keep the tarball, runbook log, receipt, summary and core report together (and the Compose log on a failure).
4. Record every FAIL or INCONCLUSIVE row, the NOT JUDGED items, the share drain's unresolved-accept count (evidence only), the expected refusals and any log truncation.

Any verdict other than `ACCEPTED`: box 10 is open. Triage with the runbook; a product fix is a new candidate and a new acceptance run.

Known limits a green run does not cover: recovery handler and commit pairing, share recovery settlement, recreation pause/resume and assignment coverage, regex consumption, per-probe delivery on auxiliary topics and the last recreated incarnations' final drain.
