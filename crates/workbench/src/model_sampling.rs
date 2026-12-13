//! Shared models.json sampling layers for chat request construction.
use std::collections::BTreeMap;

use pi_rs::{Error, Result, ollama::validate_sampling};
use serde::Deserialize;
use serde_json::Value;

use crate::model_thinking_levels::LEVELS;

#[derive(Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct ModelSampling {
    sampling_params: BTreeMap<String, Value>,
    sampling_params_by_thinking_level: BTreeMap<String, BTreeMap<String, Value>>,
}

impl ModelSampling {
    pub(super) fn overlay(&mut self, overrides: &Self) {
        self.sampling_params
            .extend(overrides.sampling_params.clone());
        for (level, params) in &overrides.sampling_params_by_thinking_level {
            self.sampling_params_by_thinking_level
                .entry(level.clone())
                .or_default()
                .extend(params.clone());
        }
    }

    pub(super) fn for_level(&self, level: &str) -> BTreeMap<String, Value> {
        let mut sampling = self.sampling_params.clone();
        if let Some(params) = self.sampling_params_by_thinking_level.get(level) {
            sampling.extend(params.clone());
        }
        sampling
    }

    pub(super) fn validate_chat(&self, extra_managed_fields: &[&str]) -> Result<()> {
        let validate = |params: &BTreeMap<String, Value>| {
            validate_sampling(params)?;
            if let Some(field) = extra_managed_fields
                .iter()
                .find(|field| params.contains_key(**field))
            {
                return Err(Error::Config(format!(
                    "sampling parameter {field:?} is managed by the thinking binding"
                )));
            }
            Ok(())
        };
        validate(&self.sampling_params)?;
        for (level, params) in &self.sampling_params_by_thinking_level {
            if !LEVELS.contains(&level.as_str()) {
                return Err(Error::Config(format!(
                    "unknown sampling thinking level {level:?}"
                )));
            }
            validate(params)?;
        }
        Ok(())
    }
}
