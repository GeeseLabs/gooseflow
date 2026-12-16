// Copyright 2026 GooseFlow Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Arrow's wasm32-only ahash feature needs compile-time u64 seeds. Use the
//! build host's RNG directly to avoid the CC0 dependency of const-random.
use proc_macro::Literal;
use proc_macro::TokenStream;
use proc_macro::TokenTree;

#[proc_macro]
pub fn const_random(input: TokenStream) -> TokenStream {
    assert_eq!(
        input.to_string(),
        "u64",
        "only ahash u64 seeds are supported"
    );
    let seed = getrandom::u64().expect("build host RNG unavailable");
    TokenTree::Literal(Literal::u64_suffixed(seed)).into()
}
