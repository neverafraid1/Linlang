fn main() -> emby_app::AppResult<()> {
    println!("{}", emby_app::user_helpers::hash_password("admin123")?);
    Ok(())
}
