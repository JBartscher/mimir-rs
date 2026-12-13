//! Ported from github.com/grafana/mimir/pkg/streaminglabelvalues/params.go

#![allow(non_snake_case, non_upper_case_globals)]

use std::fmt;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct FuzzAlg(pub u8);

#[allow(non_upper_case_globals)]
impl FuzzAlg {
    pub const Subsequence: FuzzAlg = FuzzAlg(0);
    pub const JaroWinkler: FuzzAlg = FuzzAlg(1);
    pub const SubstringLeft: FuzzAlg = FuzzAlg(2);
    pub const Substring: FuzzAlg = FuzzAlg(3);
}

pub const FuzzAlgSubsequence: FuzzAlg = FuzzAlg::Subsequence;
pub const FuzzAlgJaroWinkler: FuzzAlg = FuzzAlg::JaroWinkler;
pub const FuzzAlgSubstringLeft: FuzzAlg = FuzzAlg::SubstringLeft;
pub const FuzzAlgSubstring: FuzzAlg = FuzzAlg::Substring;

impl Default for FuzzAlg {
    fn default() -> Self {
        Self::Subsequence
    }
}

impl fmt::Debug for FuzzAlg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for FuzzAlg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Params {
    pub Terms: Vec<String>,
    pub CaseSensitive: bool,
    pub FuzzAlg: FuzzAlg,
    pub FuzzThreshold: i32,
}

impl Params {
    fn validate(&self) -> Result<(), String> {
        match self.FuzzAlg {
            FuzzAlgSubsequence | FuzzAlgJaroWinkler | FuzzAlgSubstringLeft | FuzzAlgSubstring => {}
            other => return Err(format!("unknown fuzz algorithm {other}")),
        }
        if !(0..=100).contains(&self.FuzzThreshold) {
            return Err(format!(
                "fuzz threshold {} out of [0,100]",
                self.FuzzThreshold
            ));
        }
        for (idx, term) in self.Terms.iter().enumerate() {
            if term.is_empty() {
                return Err(format!("search term {idx} is empty"));
            }
        }
        Ok(())
    }
}

#[allow(non_snake_case)]
pub fn NewParams(
    terms: Vec<String>,
    case_sensitive: bool,
    fuzz_alg: FuzzAlg,
    threshold: i32,
) -> Result<Params, String> {
    let params = Params {
        Terms: terms,
        CaseSensitive: case_sensitive,
        FuzzAlg: fuzz_alg,
        FuzzThreshold: threshold,
    };
    params.validate()?;
    Ok(params)
}
