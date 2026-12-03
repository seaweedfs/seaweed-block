# Volume START ownership observation

Bindings reserve prepared targets. Registration does not change the current authority line or committed placement, so a unique binding is not ownership evidence.

QueryWorkspace's block-internal `current_holder` field carries a WorkspaceIdentity (volume, replica, epoch and server). The master populates this read-only fact from its current published authority line and existing `workspaceLineOwner` resolver, which uses an issued owner or committed placement/topology. It never selects an owner from prepared bindings. The RPC keeps its existing caller roles and adds no authorization path or stored state.

Before a line exists, a positive `never_published` reply (no line, lease, ACK or move history) permits the holder's first launch. A master from the previous version omits both fields; its successful replies select legacy start/stop without a new revoke. Bindings do not supply ownership proof.

For an existing line, START requires `current_holder` and consistency with the current lease/move facts. A modern master with an unreadable owner returns an error instead of an ambiguous absent-field reply. Unreadable owners or inconsistent facts cause typed `volume_start_owner_unknown`. START does not fall back to move/ACK/binding inference and does not fill in a forced-move command. The refusal states that an operator who independently knows the host must select any forced move's `--target-host`; it cannot choose that target.

The authoritative observation also covers a line at its first grant with no move or ACK. It preserves ordinary unrevoked first start and unbound legacy stop/start: no binding means cut and unit stop without revoke, then existing-line start after checking the master-reported owner. A prepared-only B cannot become owner of A's legacy line.

Projection: `StopAndRestart.ReadClean`, `MoveAdmission.ReadForMove`. Controls cover a real legacy placement A with only a prepared target B, both before and after revocation; ordinary unbound stop/start; and an older reply with move/ACK facts but neither observation field, using the legacy path with no new move or revoke.

The current-holder observation supplies first-grant ownership directly. Any later protocol relocation must preserve the same authoritative predicate and missing-field refusal.

A new master answers every successful query with either `current_holder` or `never_published`. If an existing line has no readable owner it returns FailedPrecondition, so it cannot be mistaken for the older protocol. Stop disables the systemd unit even when already inactive; start enables it. A stopped volume stays stopped across reboot.
