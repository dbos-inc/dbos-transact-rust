/// The registrations auto upgrade covers, sorted: those that enrolled, and, with `default` on,
/// those that did not opt out.
pub(crate) fn enrolled(workflows: &RegistrySnapshot, default: bool) -> Vec<QualifiedWorkflowName> {
    let mut enrolled: Vec<QualifiedWorkflowName> = workflows
        .iter()
        .filter(|(_, workflow)| workflow.auto_upgrade.unwrap_or(default))
        .map(|(name, _)| name.clone())
        .collect();
    enrolled.sort_by(|a, b| {
        (a.name(), a.class_name(), a.config_name()).cmp(&(
            b.name(),
            b.class_name(),
            b.config_name(),
        ))
    });
    enrolled
}

/// The enterprise crate that builds the pass, when any workflow enrolled.
pub(crate) fn enterprise(
    config: &Config,
    enrolled: &[QualifiedWorkflowName],
) -> Result<Option<Enterprise>> {
    if enrolled.is_empty() {
        return Ok(None);
    }
    // The entitlement check passes on DBOS Cloud without the crate.
    config.enterprise.clone().map(Some).ok_or_else(|| {
        crate::enterprise::missing_crate(crate::entitlements::AUTO_UPGRADE.description)
    })
}

