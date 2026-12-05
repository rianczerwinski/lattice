# Allocation runtime

Internal scheduled integrity mechanics. Import through `lattice.allocation_runtime`; helper modules share one package identity so descriptor probes and Completion use the same observation gate. The scheduled caller validates its inherited reservation and source closure, then executes `python -B -m lattice.allocation_runtime.integrity_entry23` through the package-local supervisor and guardian.

The existing installer includes this package through the tracked `lattice` release input. These mechanics need no external helper directory or private development path. Existing admission, ownership, freshness, resource and descendant refusals remain required. Installed and full native qualification are separate from source regression evidence.

## Linux write restriction

The Linux pre-exec entry point `linux_write_fence.exec_backup_with_write_fence` applies the native write rules and executes the prepared worker in the same process. The enclosing launcher supplies the independently admitted directory identities, exact command and environment, and paths for any inherited worker or repository handles. Its setup process has one thread. Pipes and `/dev/null` may serve as standard streams. Any other handle that survives exec must identify its declared directory or ordinary file under an admitted write root. The callable aborts before exec on a different inode or an extra inherited handle.

Managed launch still requires an effective quota and headroom, a bound mount with no unaccounted writable descendants or aliases, the native ownership leases and a qualified cgroup. This callable protects handled filesystem mutations. The worker's read, network, authentication and publication constraints belong to the enclosing route. The Mac runtime selects its existing entry point.

### Quota-backed Linux entry point

Use `linux_backup_volume.exec_zfs_backup` for an admitted ZFS backup worker. The launcher supplies the approved child dataset name, GUID, mountpoint and byte quota, the required bytes from its held lease, and the exact write roots and inherited handles. Before executing, the entry checks the effective ZFS properties, current mount topology, pinned write roots, and both ZFS and filesystem headroom. It calls the write fence in the same process. The enclosing launcher keeps the native leases, cgroup and administrative control of the mount topology for the run. The headroom check observes space at launch and provides no reservation. An uncapped dataset, a bind-mounted subtree, a mount alias or a nested mount refuses launch.
