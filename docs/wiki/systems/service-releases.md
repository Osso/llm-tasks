# Release Manager operator guide

See the [service release contract](../../specs/service-releases.md).

1. On `aso`, outside the managed signing session, run `PATH=/opt/release-manager/bin:$PATH with-nix-daemon ./deploy.sh build` from a clean checkout. It uses Git, Nix, and `release-manager`; it prints `REV DIGEST` and leaves the tree in `/syncthing/AgentShared/llm-tasks/REV` for Maintenance. The flake uses the same nixpkgs lock entry as Sakuin and builds a static `x86_64-linux` program, which needs no loader and no libraries on the host.
2. In the managed session, with that tree bound read-only at `/opt/release-manager/releases/REV`, run `./deploy.sh publish REV DIGEST`. The wrapper uses `/opt/release-manager/bin/release-manager` with `https://releases.localdomain:9443` and `/etc/release-manager/nas-ca.pem`.
3. Run `./deploy.sh stage DIGEST`, then `./deploy.sh activate DIGEST` when ready. To select a previous release, run `./deploy.sh rollback DIGEST` with its digest. Use `./deploy.sh status` to confirm the installed and running digest is healthy.

The wrapper does not retry. If a request is not confirmed, check RM job history. Use the printed job ID if one is available.
