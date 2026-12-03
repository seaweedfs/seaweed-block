# Trusted-base pull request gates

GitHub's public-repository default event policy began enforcing its block on `pull_request_target` on December 2, 2026. A blocked run has `conclusion: startup_failure`, zero jobs and an annotation directing administrators to configure an Actions policy. This happens before YAML steps or runner selection execute. For example, [spec trace run 47190509291](https://github.com/seaweedfs/seaweed-block/actions/runs/47190509291) carries that annotation.

The two affected workflows intentionally use the default-branch workflow and base-owned validators. They inspect PR commits as Git objects, never check out or execute PR code, and pass the title/body through environment variables. Changing their trigger to `pull_request` would let a PR change its own required gate. Keep their current event, read-only token and trusted-base checkout.

## Administrator action

Merging this file does not change repository settings. A repository administrator must create or update an applicable event policy. The checked-in `trusted-pr-gates.json` is the reviewable API payload: it permits `pull_request_target` only for the two exact workflow paths and targets no other workflow. It does not grant token or actor permissions.

1. In repository **Settings > Actions > Policies**, inspect existing repository and inherited policies. Keep unrelated restrictions. If an applicable organization/enterprise restriction also blocks this event, its owner must adjust that restriction; a repository policy cannot override it.
2. If there is no applicable custom event policy, create one using the reviewed payload (requires repository Administration write permission):

   ```sh
   gh api --method POST repos/seaweedfs/seaweed-block/actions/policies \
     --input .github/actions-policies/trusted-pr-gates.json
   ```

   Record the returned policy ID in the change record. If the policy already exists, edit that policy in the UI rather than creating duplicates. Review its workflow conditions and existing restrictions before applying a replacement payload.
3. Confirm the policy is **Active** and its path conditions name only `spec-trace.yml` and `post-merge-review.yml`. Other workflows remain subject to their existing policies.
4. Re-run the two blocked gate runs or observe the next normal PR event. Confirm each run creates jobs and reaches its validator/no-label step instead of `startup_failure`. Then verify the labelled paths gate and an invalid spec description are refused by their existing controls. Record the two resulting run URLs; do not claim restoration from the policy edit alone.

A read-only contributor token can inspect public runs but may receive 403/404 for the policy API. Do not add an administrator credential to either workflow or change the checkout to a PR ref to work around that restriction.

## References

- [Default policy and enforcement date](https://docs.github.com/en/actions/reference/security/securely-using-pull_request_target#default-policy-for-pull_request_target)
- [Workflow execution policies and their scope](https://docs.github.com/en/actions/how-tos/administer/control-workflow-execution)
- [Repository policy API and required permission](https://docs.github.com/en/rest/actions/policies#create-a-repository-actions-policy)
