{
  description = "llm-tasks service and CLI";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";

  outputs =
    { self, nixpkgs }:
    let
      pkgs = nixpkgs.legacyPackages.x86_64-linux;
    in
    {
      # Static: the NAS has no loader and no libraries for a dynamic program.
      packages.x86_64-linux.llm-tasks = pkgs.pkgsStatic.rustPlatform.buildRustPackage {
        pname = "llm-tasks";
        version = "0.1.0";
        src = self;
        cargoLock = {
          lockFile = ./Cargo.lock;
          # secrets-broker-client; Cargo.lock pins its revision.
          allowBuiltinFetchGit = true;
        };
        # CI runs the Rust test suite separately.
        doCheck = false;
      };
    };
}
