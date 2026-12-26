# Third-party provenance

The MIT license at the repository root applies to the project's original code
and documentation. Existing third-party licenses and notices take precedence
for third-party material:

- PolyStrata / Strata upstream and derived patch fragments: MIT,
  [notice](licenses/PolyStrata-MIT.txt). Source pin in release/pinned-release.json.
- Embedded language policy: Apache-2.0 and Strata MIT fragments,
  [license](engine/language-policy/LICENSE) and [notice](engine/language-policy/NOTICE).
- Tokenizer data and upstream model materials: Apache-2.0,
  [license](licenses/model-LICENSE.txt); exact model revision in the release manifest.
  Model weights are not redistributed.
- llama.cpp UI: upstream MIT [notice](licenses/llama.cpp-MIT.txt). Compiled UI
  assets are obtained directly from the official release by the UI retrieval
  script, not redistributed in this repository. Its bundled dependencies retain
  their respective upstream licenses.
- Rust dependencies are resolved through Cargo.lock and retain their individual
  licenses. CUDA libraries and other executables are not redistributed.

No affiliation with or endorsement by the upstream projects is implied.
