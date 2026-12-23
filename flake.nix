{
  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs";
    naersk.url = "github:nix-community/naersk";
    rust-overlay.url = "github:oxalica/rust-overlay";
  };

  outputs =
    {
      nixpkgs,
      naersk,
      rust-overlay,
      ...
    }:
    let
      system = "x86_64-linux";
      pkgs = import nixpkgs {
        inherit system;
        overlays = [ (import rust-overlay) ];
      };

      toolchain = (pkgs.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml).override {
        extensions = [
          "clippy"
          "rustfmt"
        ];
      };

      naersk' = pkgs.callPackage naersk {
        cargo = toolchain;
        rustc = toolchain;
      };
    in
    {
      packages.${system}.default = naersk'.buildPackage {
        src = ./.;
        nativeBuildInputs = [ ];
        RUST_SRC_PATH = pkgs.rustPlatform.rustLibSrc;
      };

      devShells.${system}.default = pkgs.mkShell {
        nativeBuildInputs = [
          toolchain
          pkgs.pkg-config
        ]
        ++ pkgs.lib.optionals (pkgs ? clippy) [ ]
        ++ (
          # Reuse build-time native inputs without duplicating toolchain
          [ ]);

        RUST_SRC_PATH = pkgs.rustPlatform.rustLibSrc;
        LD_LIBRARY_PATH = pkgs.lib.makeLibraryPath [ ];
      };
    };
}
