# FlowGrid — product guide and edition specification

**Public engineering preview; no paid edition is available.** Product focus: Local DAG run operations and comparison. Community and the merged preview are implemented; other tier descriptions are proposed requirements.

## Setup and first workflow

Python 3.11+. Install with `python -m pip install -e .`, run `pytest` and `python examples/recovery_demo.py`.

Given a RunJournal database containing two run IDs, use `from flowgrid.run_compare import compare_runs; print(compare_runs("runs.db", "baseline", "candidate"))`. The function compares run status in a read-only snapshot. Missing runs fail; missing files are not created. Compare actual equivalent workflow revisions, not just their statuses.

## Verification and troubleshooting

- Run the README verification commands on the checked-out revision.
- [Post-merge CI evidence](https://github.com/srikarreddy-dev/FlowGrid/actions/runs/48640306384) is historical, not a warranty.
- Reproduce with synthetic inputs. Record commit, environment, configuration and sanitized errors in bug reports. Do not upload secrets or confidential data.
- If a report is incomplete or fails, investigate rather than assuming a safe or correct result.

## Edition specification

| Edition | Scope | Release requirement |
|---|---|---|
| Community | Existing documented core | Available; version and limitations in README |
| Pro | Read-only run and task-state comparison; dependency-cause diagnosis, bounded run exports and revision-aware comparison | Preview available; remaining features require documented API, positive and negative tests, clean-install verification and versioned outputs |
| Team | Shared workflow catalog, scoped operator actions, review and configuration versioning | Planned; demonstrate scope isolation, authorized collaboration, configuration history and conflict handling |
| Enterprise | Durable isolated execution, access control, audit/retention, recovery and side-effect testing | Planned; threat model, least privilege, recovery/retention tests, independent review and support terms |
| Commercial/OEM | Support, integration and separately negotiated add-ons | Not offered; ownership, dependency and written agreement review required |

## Security and operational boundaries

Local trusted Python tasks only; no distributed scheduler, sandbox, forced cancellation or exactly-once side effects. No service-level agreement, hosted service or compliance certification is promised. Use only supported, trusted inputs.

## Licensing and distribution

Existing MIT grants remain unchanged. Publicly released preview code is not proprietary or paywalled. Future paid offerings may provide support, managed services or separately developed add-ons only after rights and dependency review. This guide sets no commercial terms, pricing, or entitlement service.

## Release checklist

- [ ] Complete remaining Pro functionality with end-to-end tests.
- [ ] Complete Team and Enterprise isolation, governance and audit controls.
- [ ] Confirm ownership and notices; obtain approval of commercial terms.
- [ ] Publish versioned artifacts, user/administrator guides and upgrade/rollback notes.
- [ ] Independently review and document support/security contact arrangements.

## Task comparison preview

Call `compare_task_states(path, baseline, candidate)` from `flowgrid.run_compare` to compare the most recent recorded state and attempt count per task. Added or removed task names have a null side. It uses a read-only SQLite snapshot and rejects more than 10,000 returned rows. No task output or error text is returned. This is metadata comparison, not dependency-cause inference; compare equivalent workflow definitions and do not use the report to resume a run automatically.

## Reviewed baseline workflow (local collaboration preview)

Use `workflow_fingerprint(workflow, revision)` and `verify_workflow_revision(workflow, revision, expected_sha256)` from `flowgrid.run_compare` to pin reviewed task topology and retry settings. A changed revision or configuration fails verification. Callable code, dependencies outside the DAG and closure state are not hashed; use a trusted source revision separately. No tasks run and execution is not authorized.

## Audit evidence preview

Use `execution_evidence(path, run_id)` from `flowgrid.run_compare` for ordered event sequence, task name, state, attempt count and run status in one read-only SQLite transaction. Error text and results are excluded. Verify with `verify_execution_evidence(evidence, expected_sha256)` and an independently retained digest. Task names can still be sensitive. This is a bounded snapshot, not a durable authenticated audit trail or proof of task effects.

## Release source inventory

Run `python3 tools/release_inventory.py > /tmp/source-inventory.json` from a clean repository root and `python3 tools/release_inventory.py --verify /tmp/source-inventory.json` against the same revision. CI tests the inventory tool and archives a bounded, deterministic manifest of tracked regular files, Git blob IDs and SHA-256 hashes of checkout bytes. Dirty tracked files and unsupported file types fail closed; untracked files are intentionally excluded. This requires a trusted checkout with no concurrent writer, and line-ending conversion can change hashes. It is a source inventory, not a dependency SBOM, signed provenance, reproducible binary build or security certification. Retain the manifest independently.

## Package verification

CI builds the source distribution and wheel, checks distribution metadata with Twine, installs the wheel in a fresh virtual environment outside the source tree, runs pip check and imports the installed module. It archives the packages and SHA-256 checksums as CI artifacts. This is package validation, not publication to a package registry, independent reproducibility or stable release approval. The current release-candidate version is unchanged.
