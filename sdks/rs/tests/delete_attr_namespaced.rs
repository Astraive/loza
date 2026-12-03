use loza::{Attr, EventContext, Params};

#[test]
fn delete_attr_removes_namespaced_attributes() {
    let mut ctx = EventContext::new("svc", Params::new("test.event"));

    ctx.set_attr("user.email", "a@example.com");
    ctx.set_attr("tenant.id", "tenant-1");
    ctx.set_attr("http.method", "GET");
    ctx.set_attr("resource.name", "orders");
    ctx.set_attr("plain", "value");

    assert!(ctx.user.contains_key("email"));
    assert!(ctx.tenant.contains_key("id"));
    assert!(ctx.http.contains_key("method"));
    assert!(ctx.resource.contains_key("name"));
    assert!(ctx.attrs.contains_key("plain"));

    ctx.delete_attr("user.email");
    ctx.delete_attr("tenant.id");
    ctx.delete_attr("http.method");
    ctx.delete_attr("resource.name");
    ctx.delete_attr("plain");

    assert!(!ctx.user.contains_key("email"));
    assert!(!ctx.tenant.contains_key("id"));
    assert!(!ctx.http.contains_key("method"));
    assert!(!ctx.resource.contains_key("name"));
    assert!(!ctx.attrs.contains_key("plain"));
}

#[test]
fn delete_attr_removes_nested_dotted_keys() {
    let mut ctx = EventContext::new("svc", Params::new("test.event"));

    ctx.set_attr("user.profile.email", "a@example.com");
    ctx.set_attr("custom.deep.value", 42);

    assert_eq!(ctx.user["profile"]["email"].as_str(), Some("a@example.com"));
    assert_eq!(ctx.attrs["custom"]["deep"]["value"].as_i64(), Some(42));

    ctx.delete_attr("user.profile.email");
    ctx.delete_attr("custom.deep.value");

    assert!(ctx.user["profile"].get("email").is_none());
    assert!(ctx.attrs["custom"]["deep"].get("value").is_none());
}

#[test]
fn delete_attr_removes_appended_dotted_namespace_attributes() {
    let mut ctx = EventContext::new("svc", Params::new("test.event"));

    ctx.append_attr(Attr::new("user.profile.name", "Ada"));
    ctx.append_attr(Attr::new("tenant.account.id", "tenant-1"));
    ctx.append_attr(Attr::new("http.headers.content_type", "application/json"));
    ctx.append_attr(Attr::new("resource.host.name", "api.example.com"));

    assert_eq!(ctx.user["profile.name"].as_str(), Some("Ada"));
    assert_eq!(ctx.tenant["account.id"].as_str(), Some("tenant-1"));
    assert_eq!(
        ctx.http["headers.content_type"].as_str(),
        Some("application/json")
    );
    assert_eq!(ctx.resource["host.name"].as_str(), Some("api.example.com"));

    ctx.delete_attr("user.profile.name");
    ctx.delete_attr("tenant.account.id");
    ctx.delete_attr("http.headers.content_type");
    ctx.delete_attr("resource.host.name");

    assert!(!ctx.user.contains_key("profile.name"));
    assert!(!ctx.tenant.contains_key("account.id"));
    assert!(!ctx.http.contains_key("headers.content_type"));
    assert!(!ctx.resource.contains_key("host.name"));
}

#[test]
fn delete_attr_prefers_flat_dotted_key_before_nested_key() {
    let mut ctx = EventContext::new("svc", Params::new("test.event"));

    ctx.set_attr("user.profile.name", "nested");
    ctx.append_attr(Attr::new("user.profile.name", "flat"));

    assert_eq!(ctx.user["profile.name"].as_str(), Some("flat"));
    assert_eq!(ctx.user["profile"]["name"].as_str(), Some("nested"));

    ctx.delete_attr("user.profile.name");

    assert!(!ctx.user.contains_key("profile.name"));
    assert_eq!(ctx.user["profile"]["name"].as_str(), Some("nested"));

    ctx.delete_attr("user.profile.name");

    assert!(ctx.user["profile"].get("name").is_none());
}

#[test]
fn delete_attr_ignores_missing_keys() {
    let mut ctx = EventContext::new("svc", Params::new("test.event"));

    ctx.set_attr("user.email", "a@example.com");
    ctx.delete_attr("user.missing");
    ctx.delete_attr("tenant.missing");
    ctx.delete_attr("http.missing");
    ctx.delete_attr("resource.missing");
    ctx.delete_attr("custom.missing.deep");

    assert_eq!(ctx.user["email"].as_str(), Some("a@example.com"));
}
