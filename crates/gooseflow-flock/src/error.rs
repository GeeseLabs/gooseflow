// Copyright 2026 GooseFlow Developers
//
// Licensed under the Elastic License 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Structured error type (`FlockError`) and `exn` result alias for `gooseflow-flock`.

use std::fmt;

pub use exn::Exn;
pub use exn::Frame;
pub use exn::OptionExt;
pub use exn::ResultExt;
pub use exn::bail;
pub use exn::ensure;

/// Context error for Flock SQL parsing, cascade planning, HTTP execution,
/// local Iceberg metadata loading, and lag-driven control loops.
#[derive(Debug)]
pub struct FlockError(pub String);

impl FlockError {
    pub fn new(msg: impl Into<String>) -> Self {
        Self(msg.into())
    }
}

impl fmt::Display for FlockError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for FlockError {}

/// Convenience `exn::Result` alias for `gooseflow-flock`.
pub type Result<T> = exn::Result<T, FlockError>;
