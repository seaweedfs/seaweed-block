# Volume START ownership observation

Bindings reserve prepared targets. Registration does not change the current authority line or committed placement, so a unique binding is not ownership evidence.

The existing QueryWorkspace reply can prove the current holder through either an issued move at the current lease epoch naming that host, or a recorded ACK naming that server and replica at the current epoch. Conflicting or absent witnesses give typed `volume_start_owner_unknown`. START does not fill in a forced-move command for an unproved host.

A line still at its first grant whose stop recorded no ACK has neither witness. The refusal states this cost. An operator who independently knows the correct host can use the forced-move operation and select its `--target-host`; the CLI cannot infer that selection from a prepared binding. A forced move retains its existing explicit confirmation, lease-barrier and possible-loss rules.

Projection: `StopAndRestart.ReadClean`, `MoveAdmission.ReadForMove`. The requested revoked-source/prepared-target producer control exercises this limit. Admission of an ordinary unrevoked START without either witness remains a separate model decision; the current strict-refusal head does not claim legacy first-start/restart qualification.

## Planned v1.1.2 follow-up

Expose the authority line's owner server in QueryWorkspace's lease fact as one additive field, populated by the master's existing `workspaceLineOwner` resolver (issued owner or committed placement/topology). This restores owner-specific advice for a first-grant line without guessing from endpoints or reservations. Model the observation and its unknown case before projecting the field; it must not change who may issue a move or serve I/O.
