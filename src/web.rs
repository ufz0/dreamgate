use std::hash::{DefaultHasher, Hash, Hasher};

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::{Router, middleware, routing};
use tower_http::services::ServeDir;

use crate::state::State;

const DIRECTORY: &str = "web";

// The dashboard's files. They change with an update of the gateway, and a page from after one with a script from
// before it does not work, so a cache is told to ask whether a file is still the current one each time.
pub fn files() -> Router<State> {
    Router::new()
        .route("/", routing::get(page))
        .route("/index.html", routing::get(page))
        .fallback_service(ServeDir::new(DIRECTORY))
        .layer(middleware::map_response(revalidated))
}

async fn revalidated(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response
}

// The page names its script and its style by what is in them. A proxy can keep a file for longer than the header asks,
// as Cloudflare does with its default browser cache time, and a changed file under an address nothing has seen
// is not one it can have kept. The files are read for every page, so a change to them still shows on reload. One that
// cannot be read keeps its plain name, so the page is still served without it.
async fn page() -> Response {
    let read = tokio::task::spawn_blocking(|| {
        let mut html = std::fs::read_to_string(format!("{DIRECTORY}/index.html"))?;
        for (attribute, file) in [("href", "style.css"), ("src", "app.js")] {
            if let Ok(contents) = std::fs::read(format!("{DIRECTORY}/{file}")) {
                html = html.replace(
                    &format!("{attribute}=\"{file}\""),
                    &format!("{attribute}=\"{file}?v={}\"", fingerprint(&contents)),
                );
            }
        }
        Ok::<_, std::io::Error>(html)
    });
    match read.await {
        Ok(Ok(html)) => Html(html).into_response(),
        // As the file server answers for a file that is not there.
        Ok(Err(err)) => {
            tracing::warn!("{DIRECTORY}/index.html could not be read: {err}");
            StatusCode::NOT_FOUND.into_response()
        }
        Err(err) => crate::api::server_error(err),
    }
}

fn fingerprint(contents: &[u8]) -> String {
    let mut hasher = DefaultHasher::new();
    contents.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

#[cfg(test)]
mod tests {
    use super::fingerprint;

    #[test]
    fn a_fingerprint_changes_with_the_contents_and_only_with_them() {
        assert_eq!(fingerprint(b"one"), fingerprint(b"one"));
        assert_ne!(fingerprint(b"one"), fingerprint(b"two"));
    }
}
