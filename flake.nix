{
  description = "llm-tasks service and CLI";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";

  outputs =
    { self, nixpkgs }:
    let
      pkgs = nixpkgs.legacyPackages.x86_64-linux;
    in
    {
      packages.x86_64-linux.llm-tasks = pkgs.rustPlatform.buildRustPackage {
        pname = "llm-tasks";
        version = "0.1.0";
        src = self;
        cargoLock.lockFile = ./Cargo.lock;
        # CI runs the Rust test suite separately.
        doCheck = false;
      };
    };
}
