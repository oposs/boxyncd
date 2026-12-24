fn main() {
    let date = build_date();
    println!("cargo:rustc-env=BUILD_DATE={date}");
    println!("cargo:rerun-if-env-changed=SOURCE_DATE_EPOCH");
    // sqlx::migrate! does not make cargo notice a new file.
    println!("cargo:rerun-if-changed=migrations");

    // Load .env file for dev builds (credentials for Box API).
    // Environment variables (e.g. from CI secrets) take precedence.
    load_dotenv();
}

fn load_dotenv() {
    let env_path = std::path::Path::new(".env");
    println!("cargo:rerun-if-changed=.env");
    let content = match std::fs::read_to_string(env_path) {
        Ok(c) => c,
        Err(_) => return,
    };
    for line in content.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((key, value)) = line.split_once('=') {
            let key = key.trim();
            let value = value.trim();
            // Don't override vars already set in the environment
            if std::env::var(key).is_err() {
                println!("cargo:rustc-env={key}={value}");
            }
        }
    }
}

/// The build date as YYYY-MM-DD (UTC), from SOURCE_DATE_EPOCH for
/// reproducible builds, otherwise from the clock. Computed here instead of
/// calling date(1): `date -d @<epoch>` is GNU-only, and on macOS it printed
/// nothing, leaving `boxyncd --version` with an empty date.
fn build_date() -> String {
    let secs = std::env::var("SOURCE_DATE_EPOCH")
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0)
        });
    let (y, m, d) = civil_from_days(secs.div_euclid(86_400));
    format!("{y:04}-{m:02}-{d:02}")
}

/// Days since 1970-01-01 to a proleptic Gregorian (year, month, day),
/// after Howard Hinnant's civil_from_days.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m, d)
}
