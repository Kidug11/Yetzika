use std::{
    collections::{HashSet, VecDeque},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use clap::Parser;
use futures_util::{stream::FuturesUnordered, StreamExt};
use reqwest::{redirect::Policy, Client, Response};
use scraper::{Html, Selector};
use serde::Serialize;
use tokio::{fs::OpenOptions, io::AsyncWriteExt, time::sleep};
use url::Url;

const DEFAULT_SEED: &str = "https://news.ycombinator.com/";
const DEFAULT_USER_AGENT: &str = "Yetzika/0.1 (+https://github.com/Kidug11/Yetzika)";

#[derive(Debug, Parser)]
#[command(name = "yetzika", about = "A concurrent Rust web crawler")]
struct Cli {
    /// Seed URL to crawl. Repeat for multiple seeds.
    #[arg(long = "seed", default_value = DEFAULT_SEED)]
    seeds: Vec<String>,

    /// JSONL output file.
    #[arg(long, short, default_value = "data.jsonl")]
    output: PathBuf,

    /// Maximum number of pages to fetch.
    #[arg(long, default_value_t = 100)]
    max_pages: usize,

    /// Maximum link depth from a seed.
    #[arg(long, default_value_t = 2)]
    max_depth: u32,

    /// Number of concurrent requests.
    #[arg(long, default_value_t = 8)]
    concurrency: usize,

    /// Delay between request starts in milliseconds.
    #[arg(long, default_value_t = 250)]
    delay_ms: u64,

    /// Request timeout in seconds.
    #[arg(long, default_value_t = 20)]
    timeout_seconds: u64,

    /// Number of retries for transport and retryable HTTP errors.
    #[arg(long, default_value_t = 2)]
    retries: usize,

    /// Maximum response body size in megabytes.
    #[arg(long, default_value_t = 10)]
    max_response_mb: usize,

    /// Restrict crawling to the seed hosts.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    same_host: bool,

    /// Additional host to permit when --same-host is enabled.
    #[arg(long = "allow-host")]
    allowed_hosts: Vec<String>,

    /// HTTP User-Agent header.
    #[arg(long, default_value = DEFAULT_USER_AGENT)]
    user_agent: String,
}

#[derive(Debug, Serialize)]
struct ScrapeRecord {
    url: String,
    depth: u32,
    status: Option<u16>,
    content_type: Option<String>,
    title: Option<String>,
    description: Option<String>,
    canonical_url: Option<String>,
    language: Option<String>,
    text: String,
    links: Vec<String>,
    fetched_at: DateTime<Utc>,
    error: Option<String>,
}

impl ScrapeRecord {
    fn new(url: &Url, depth: u32) -> Self {
        Self {
            url: url.to_string(),
            depth,
            status: None,
            content_type: None,
            title: None,
            description: None,
            canonical_url: None,
            language: None,
            text: String::new(),
            links: Vec::new(),
            fetched_at: Utc::now(),
            error: None,
        }
    }
}

struct CrawlerConfig {
    client: Client,
    delay: Duration,
    retries: usize,
    max_response_bytes: usize,
    same_host: bool,
    allowed_hosts: HashSet<String>,
}

struct PageResult {
    record: ScrapeRecord,
    links: Vec<Url>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    validate_cli(&cli)?;

    let seeds = parse_seeds(&cli.seeds)?;
    let allowed_hosts = build_allowed_hosts(&seeds, &cli.allowed_hosts)?;

    let client = Client::builder()
        .timeout(Duration::from_secs(cli.timeout_seconds))
        .user_agent(&cli.user_agent)
        .redirect(Policy::limited(10))
        .build()
        .context("failed to build HTTP client")?;

    let config = Arc::new(CrawlerConfig {
        client,
        delay: Duration::from_millis(cli.delay_ms),
        retries: cli.retries,
        max_response_bytes: cli.max_response_mb.saturating_mul(1024 * 1024),
        same_host: cli.same_host,
        allowed_hosts,
    });

    if let Some(parent) = cli.output.parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent).await.with_context(|| {
                format!("failed to create output directory {}", parent.display())
            })?;
        }
    }

    let mut output = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&cli.output)
        .await
        .with_context(|| format!("failed to open {}", cli.output.display()))?;

    let mut queue = VecDeque::new();
    let mut seen = HashSet::new();
    let mut scheduled = 0usize;

    for seed in seeds {
        if seen.insert(seed.clone()) {
            queue.push_back((seed, 0));
        }
    }

    let mut active: FuturesUnordered<_> = FuturesUnordered::new();

    while scheduled < cli.max_pages && active.len() < cli.concurrency {
        if let Some((url, depth)) = queue.pop_front() {
            scheduled += 1;
            active.push(fetch_page(Arc::clone(&config), url, depth));
        } else {
            break;
        }
    }

    while let Some(page) = active.next().await {
        write_record(&mut output, &page.record).await?;

        if page.record.depth < cli.max_depth {
            for link in page.links {
                if !is_allowed(&link, &config) {
                    continue;
                }
                if seen.insert(link.clone()) {
                    queue.push_back((link, page.record.depth + 1));
                }
            }
        }

        while scheduled < cli.max_pages && active.len() < cli.concurrency {
            if let Some((url, depth)) = queue.pop_front() {
                scheduled += 1;
                active.push(fetch_page(Arc::clone(&config), url, depth));
            } else {
                break;
            }
        }
    }

    output
        .flush()
        .await
        .context("failed to flush JSONL output")?;
    eprintln!(
        "Finished: wrote {scheduled} pages to {}",
        cli.output.display()
    );
    Ok(())
}

fn validate_cli(cli: &Cli) -> Result<()> {
    if cli.max_pages == 0 {
        anyhow::bail!("--max-pages must be greater than zero");
    }
    if cli.concurrency == 0 {
        anyhow::bail!("--concurrency must be greater than zero");
    }
    if cli.timeout_seconds == 0 {
        anyhow::bail!("--timeout-seconds must be greater than zero");
    }
    if cli.max_response_mb == 0 {
        anyhow::bail!("--max-response-mb must be greater than zero");
    }
    Ok(())
}

fn parse_seeds(seeds: &[String]) -> Result<Vec<Url>> {
    let mut parsed = Vec::with_capacity(seeds.len());
    for seed in seeds {
        let mut url = Url::parse(seed).with_context(|| format!("invalid seed URL: {seed}"))?;
        normalize_url(&mut url)?;
        parsed.push(url);
    }
    Ok(parsed)
}

fn build_allowed_hosts(seeds: &[Url], additional: &[String]) -> Result<HashSet<String>> {
    let mut hosts = HashSet::new();
    for seed in seeds {
        hosts.insert(
            seed.host_str()
                .context("seed URL has no host")?
                .to_ascii_lowercase(),
        );
    }
    for host in additional {
        if host.trim().is_empty() {
            anyhow::bail!("--allow-host cannot be empty");
        }
        hosts.insert(host.trim().to_ascii_lowercase());
    }
    Ok(hosts)
}

fn is_allowed(url: &Url, config: &CrawlerConfig) -> bool {
    if !is_crawlable(url) {
        return false;
    }
    if !config.same_host {
        return true;
    }
    url.host_str()
        .map(|host| config.allowed_hosts.contains(&host.to_ascii_lowercase()))
        .unwrap_or(false)
}

async fn fetch_page(config: Arc<CrawlerConfig>, url: Url, depth: u32) -> PageResult {
    let mut record = ScrapeRecord::new(&url, depth);
    sleep(config.delay).await;

    match fetch_with_retry(&config, &url).await {
        Ok(response) => {
            record.status = Some(response.status().as_u16());
            record.content_type = response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .map(ToOwned::to_owned);

            let is_html = record
                .content_type
                .as_deref()
                .map(|value| value.to_ascii_lowercase().contains("text/html"))
                .unwrap_or(false);

            if is_html {
                match read_response(response, config.max_response_bytes).await {
                    Ok(bytes) => {
                        let html = String::from_utf8_lossy(&bytes);
                        let status = record.status;
                        let content_type = record.content_type;
                        let (mut parsed, links) = parse_html(&html, &url, depth);
                        parsed.status = status;
                        parsed.content_type = content_type;
                        record = parsed;
                        return PageResult { record, links };
                    }
                    Err(error) => record.error = Some(error.to_string()),
                }
            }
        }
        Err(error) => record.error = Some(error.to_string()),
    }

    PageResult {
        record,
        links: Vec::new(),
    }
}

async fn fetch_with_retry(config: &CrawlerConfig, url: &Url) -> Result<Response> {
    let mut last_error = None;

    for attempt in 0..=config.retries {
        match config.client.get(url.clone()).send().await {
            Ok(response) => {
                let status = response.status();
                let retryable = status.as_u16() == 429 || status.is_server_error();
                if retryable && attempt < config.retries {
                    sleep(Duration::from_millis(250 * (attempt as u64 + 1))).await;
                    continue;
                }
                return Ok(response);
            }
            Err(error) => {
                last_error = Some(error);
                if attempt < config.retries {
                    sleep(Duration::from_millis(250 * (attempt as u64 + 1))).await;
                }
            }
        }
    }

    Err(last_error
        .map(anyhow::Error::new)
        .unwrap_or_else(|| anyhow::anyhow!("request failed without an error")))
}

async fn read_response(response: Response, max_bytes: usize) -> Result<Vec<u8>> {
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();

    while let Some(chunk) = stream.next().await {
        let chunk = chunk.context("failed while reading response body")?;
        if bytes.len().saturating_add(chunk.len()) > max_bytes {
            anyhow::bail!("response exceeded {max_bytes} byte limit");
        }
        bytes.extend_from_slice(&chunk);
    }

    Ok(bytes)
}

fn parse_html(html: &str, base_url: &Url, depth: u32) -> (ScrapeRecord, Vec<Url>) {
    let document = Html::parse_document(html);
    let mut record = ScrapeRecord::new(base_url, depth);

    record.title = first_text(&document, "title");
    record.description = first_attribute(&document, "meta[name=\"description\"]", "content")
        .or_else(|| first_attribute(&document, "meta[property=\"og:description\"]", "content"));
    record.canonical_url = first_attribute(&document, "link[rel~=\"canonical\"]", "href")
        .and_then(|href| base_url.join(&href).ok())
        .map(|url| normalize_url_string(url));
    record.language = first_attribute(&document, "html[lang]", "lang");

    if let Some(body) = document.select(&Selector::parse("body").unwrap()).next() {
        record.text = normalize_whitespace(&body.text().collect::<Vec<_>>().join(" "));
    }

    let link_selector = Selector::parse("a[href]").unwrap();
    let mut links = Vec::new();
    let mut link_strings = Vec::new();

    for element in document.select(&link_selector) {
        if let Some(href) = element.value().attr("href") {
            if let Ok(mut url) = base_url.join(href) {
                if normalize_url(&mut url).is_ok() {
                    let normalized = url.to_string();
                    link_strings.push(normalized);
                    links.push(url);
                }
            }
        }
    }

    record.links = link_strings;
    (record, links)
}

fn first_text(document: &Html, selector: &str) -> Option<String> {
    document
        .select(&Selector::parse(selector).ok()?)
        .next()
        .map(|element| normalize_whitespace(&element.text().collect::<Vec<_>>().join(" ")))
        .filter(|text| !text.is_empty())
}

fn first_attribute(document: &Html, selector: &str, attribute: &str) -> Option<String> {
    document
        .select(&Selector::parse(selector).ok()?)
        .next()
        .and_then(|element| element.value().attr(attribute))
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn normalize_whitespace(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn normalize_url(url: &mut Url) -> Result<()> {
    if !matches!(url.scheme(), "http" | "https") {
        anyhow::bail!("unsupported URL scheme");
    }
    url.set_fragment(None);
    Ok(())
}

fn normalize_url_string(mut url: Url) -> String {
    url.set_fragment(None);
    url.to_string()
}

fn is_crawlable(url: &Url) -> bool {
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return false;
    }

    let extension = url
        .path()
        .rsplit('/')
        .next()
        .and_then(|name| name.rsplit_once('.'))
        .map(|(_, extension)| extension.to_ascii_lowercase());

    !matches!(
        extension.as_deref(),
        Some(
            "jpg"
                | "jpeg"
                | "png"
                | "gif"
                | "webp"
                | "svg"
                | "ico"
                | "pdf"
                | "zip"
                | "gz"
                | "tar"
                | "mp3"
                | "mp4"
                | "avi"
                | "mov"
                | "woff"
                | "woff2"
                | "ttf"
                | "eot"
        )
    )
}

async fn write_record(output: &mut tokio::fs::File, record: &ScrapeRecord) -> Result<()> {
    let mut json = serde_json::to_vec(record).context("failed to serialize scrape record")?;
    json.push(b'\n');
    output
        .write_all(&json)
        .await
        .context("failed to write JSONL record")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_fragments() {
        let mut url = Url::parse("https://example.com/page#section").unwrap();
        normalize_url(&mut url).unwrap();
        assert_eq!(url.as_str(), "https://example.com/page");
    }

    #[test]
    fn filters_static_files() {
        assert!(is_crawlable(
            &Url::parse("https://example.com/article").unwrap()
        ));
        assert!(!is_crawlable(
            &Url::parse("https://example.com/image.png").unwrap()
        ));
    }

    #[test]
    fn extracts_page_fields_and_links() {
        let base = Url::parse("https://example.com/news").unwrap();
        let html = r#"
            <html lang="en">
              <head>
                <title> Example News </title>
                <meta name="description" content="A test page">
                <link rel="canonical" href="/canonical">
              </head>
              <body><p>Hello   world</p><a href="/article">Article</a></body>
            </html>
        "#;

        let (record, links) = parse_html(html, &base, 1);
        assert_eq!(record.title.as_deref(), Some("Example News"));
        assert_eq!(record.description.as_deref(), Some("A test page"));
        assert_eq!(record.language.as_deref(), Some("en"));
        assert_eq!(record.text, "Hello world Article");
        assert_eq!(
            record.canonical_url.as_deref(),
            Some("https://example.com/canonical")
        );
        assert_eq!(links.len(), 1);
        assert_eq!(links[0].as_str(), "https://example.com/article");
    }
}
