/// The section a metric auto-generates into: everything before the name's last `/`, or the unnamed catch-all (empty name) when it has none.
pub fn section_of_metric(metric_name: &str) -> &str {
    metric_name
        .rsplit_once('/')
        .map_or("", |(section, _)| section)
}
