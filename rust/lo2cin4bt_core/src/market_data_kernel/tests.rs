use super::*;

#[test]
fn scratch_quota_can_admit_multi_year_minute_execution_and_reference_evidence() {
    // Two independent streams of the same public six-year minute request.
    // This is scratch disk, not a resident-memory allowance.
    let bounded_request_rows = 3_461_760_usize * 2;
    assert!(SQLITE_MAX_PAGE_COUNT * SQLITE_PAGE_SIZE >= bounded_request_rows * 1024);
}

#[test]
fn scratch_full_is_reported_as_resource_limit_instead_of_duplicate_data() {
    let database = Connection::open_in_memory().unwrap();
    prepare_evidence_database(&database, 16).unwrap();
    let mut message = None;
    for index in 0..1024 {
        let identity = format!("{index:04}{}", "x".repeat(400));
        if let Err(error) = insert_unique_row_id(&database, "execution", &identity) {
            message = Some(error);
            break;
        }
    }
    let message = message.expect("the explicit small page quota must be enforced");
    assert!(message.contains("scratch_resource_limit"), "{message}");
    assert!(!message.contains("duplicate"), "{message}");
}

#[test]
fn actual_duplicate_identity_still_fails_closed() {
    let database = Connection::open_in_memory().unwrap();
    prepare_evidence_database(&database, 16).unwrap();
    insert_unique_row_id(&database, "execution", "same").unwrap();
    assert!(insert_unique_row_id(&database, "execution", "same").unwrap_err().contains("duplicate"));
}

#[test]
fn scratch_disk_budget_scales_with_declared_rows_without_increasing_page_cache() {
    assert_eq!(evidence_scratch_page_budget(0).unwrap(), SQLITE_MIN_PAGE_COUNT);
    assert_eq!(evidence_scratch_page_budget(8192).unwrap(), SQLITE_MIN_PAGE_COUNT);
    let multi_year = evidence_scratch_page_budget(3_461_760 * 2).unwrap();
    assert!(multi_year > SQLITE_MIN_PAGE_COUNT && multi_year <= SQLITE_MAX_PAGE_COUNT);
    assert!(multi_year * SQLITE_PAGE_SIZE >= 3_461_760 * 2 * 1024);
    assert!(evidence_scratch_page_budget(usize::MAX).unwrap_err().contains("scratch_resource_limit"));
    let ceiling_rows = SQLITE_MAX_PAGE_COUNT * SQLITE_PAGE_SIZE / SQLITE_EVIDENCE_BYTES_PER_ROW;
    assert_eq!(evidence_scratch_page_budget(ceiling_rows).unwrap(), SQLITE_MAX_PAGE_COUNT);
    assert!(evidence_scratch_page_budget(ceiling_rows + 1).unwrap_err().contains("scratch_resource_limit"));
}

#[test]
fn execution_sequence_lookup_is_scoped_and_does_not_scan_prior_rows() {
    let database = Connection::open_in_memory().unwrap();
    prepare_evidence_database(&database, SQLITE_MAX_PAGE_COUNT).unwrap();
    for (stream, symbol, count) in [("minute", "BTCUSDT", 4096), ("minute", "ETHUSDT", 3), ("daily", "BTCUSDT", 7)] {
        for sequence in 0..count {
            database.execute(
                "INSERT INTO execution_rows VALUES (?1, ?2, ?3, '2026-06-01', ?4, ?4, ?4, 100.0, 100.0, 1.0)",
                params![format!("{stream}:{symbol}:{sequence}"), stream, symbol, sequence],
            ).unwrap();
        }
    }
    let mut statement = database.prepare(super::replay::NEXT_EXECUTION_SEQUENCE_QUERY).unwrap();
    for (stream, symbol, expected) in [("minute", "BTCUSDT", 4096), ("minute", "ETHUSDT", 3), ("daily", "BTCUSDT", 7), ("new", "BTCUSDT", 0)] {
        statement.reset_status(rusqlite::StatementStatus::VmStep);
        statement.reset_status(rusqlite::StatementStatus::FullscanStep);
        let sequence: i64 = statement.query_row(params![stream, symbol], |row| row.get(0)).unwrap();
        assert_eq!(sequence, expected);
        assert_eq!(statement.get_status(rusqlite::StatementStatus::FullscanStep), 0, "sequence allocation must not scan the history");
        assert!(statement.get_status(rusqlite::StatementStatus::VmStep) < 100, "sequence allocation must have bounded work per row");
    }
}

#[test]
fn reference_availability_uses_inclusive_cutoff_before_destination_open() {
    let destination_open = 10_000;
    let order_cutoff = 9_999;
    assert!(available_by_order_cutoff(
        order_cutoff,
        order_cutoff,
        destination_open
    ));
    assert!(!available_by_order_cutoff(
        destination_open,
        order_cutoff,
        destination_open
    ));
    assert!(!available_by_order_cutoff(
        order_cutoff + 1,
        order_cutoff,
        destination_open
    ));
}

#[test]
fn serde_jcs_matches_rfc8785_property_sort_vector() {
    let value = json!({
        "\u{20ac}": "Euro Sign",
        "\r": "Carriage Return",
        "\u{fb33}": "Hebrew Letter Dalet With Dagesh",
        "1": "One",
        "\u{1f600}": "Emoji: Grinning Face",
        "\u{80}": "Control",
        "\u{f6}": "Latin Small Letter O With Diaeresis"
    });
    let canonical = String::from_utf8(serde_jcs::to_vec(&value).unwrap()).unwrap();
    let positions = [
        "Carriage Return",
        "One",
        "Control",
        "Latin Small Letter O With Diaeresis",
        "Euro Sign",
        "Emoji: Grinning Face",
        "Hebrew Letter Dalet With Dagesh",
    ]
    .map(|item| canonical.find(item).unwrap());
    assert!(positions.windows(2).all(|pair| pair[0] < pair[1]));
}

#[test]
fn serde_jcs_matches_rfc8785_appendix_c_and_identity_golden() {
    let value = json!({
        "name": "John Doe",
        "address": "2000 Sunset Boulevard",
        "city": "Los Angeles",
        "zip": "90001",
        "state": "CA"
    });
    let canonical = serde_jcs::to_vec(&value).unwrap();
    assert_eq!(
            canonical,
            br#"{"address":"2000 Sunset Boulevard","city":"Los Angeles","name":"John Doe","state":"CA","zip":"90001"}"#
        );
    assert_eq!(
        format!("{:x}", Sha256::digest(&canonical)),
        "b992200d183c74a907c47108dd8b6544fe1012a38b9ad0f8ec2e43ec63335755"
    );
}

#[test]
fn serde_jcs_matches_rfc8785_appendix_e_number_vector() {
    let value = json!({
        "time": "2019-01-28T07:45:10Z",
        "big": "055",
        "val": 3.5
    });
    assert_eq!(
        serde_jcs::to_vec(&value).unwrap(),
        br#"{"big":"055","time":"2019-01-28T07:45:10Z","val":3.5}"#
    );
}

#[test]
fn nfc_guard_rejects_decomposed_unicode() {
    assert!(validate_nfc("é").is_ok());
    assert!(validate_nfc("e\u{301}").is_err());
}

#[test]
fn sqlite_scratch_quota_fails_closed_and_tempdir_is_removable() {
    let scratch = TempDirBuilder::new()
        .prefix("lo2cin4bt-mdbv3-quota-test-")
        .tempdir()
        .unwrap();
    let scratch_path = scratch.path().to_path_buf();
    let database_path = scratch.path().join("evidence.sqlite3");
    let database = Connection::open(&database_path).unwrap();
    prepare_evidence_database(&database, 16).unwrap();
    let oversized = "x".repeat(4096);
    let mut quota_error = None;
    for index in 0..128 {
        let result = database.execute(
            "INSERT INTO row_identities(table_id, source_row_id) VALUES (?1, ?2)",
            params![format!("table-{index:04}"), oversized],
        );
        if let Err(error) = result {
            quota_error = Some(error);
            break;
        }
    }
    let error = quota_error.expect("the bounded scratch database must exhaust its page quota");
    assert!(matches!(
        error,
        rusqlite::Error::SqliteFailure(ref failure, _)
            if failure.code == rusqlite::ffi::ErrorCode::DiskFull
    ));
    drop(database);
    scratch.close().unwrap();
    assert!(!scratch_path.exists());
}

#[test]
fn sqlite_scratch_quota_cannot_exceed_server_limit() {
    let database = Connection::open_in_memory().unwrap();
    assert!(prepare_evidence_database(&database, SQLITE_MAX_PAGE_COUNT + 1).is_err());
}

#[test]
fn writer_row_group_limits_cover_the_maximum_declared_table() {
    assert_eq!(WRITER_TARGET_ROW_GROUP_ROWS, 65_536);
    assert_eq!(MAX_PARQUET_ROW_GROUPS, 2_048);
    assert!(MAX_ROWS_PER_TABLE.div_ceil(WRITER_TARGET_ROW_GROUP_ROWS) <= MAX_PARQUET_ROW_GROUPS);
}

#[test]
fn sqlite_evidence_schema_is_strict_binary_and_deterministically_indexed() {
    let database = Connection::open_in_memory().unwrap();
    prepare_evidence_database(&database, SQLITE_MAX_PAGE_COUNT).unwrap();
    let mut statement = database
            .prepare(
                "SELECT name, sql FROM sqlite_schema WHERE type IN ('table', 'index') AND sql IS NOT NULL ORDER BY name COLLATE BINARY ASC",
            )
            .unwrap();
    let definitions: BTreeMap<String, String> = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    for table in [
        "eligibility_actual",
        "execution_rows",
        "reference_rows",
        "row_identities",
        "sessions",
    ] {
        let sql = definitions.get(table).unwrap();
        assert!(sql.contains("STRICT"));
        assert!(sql.contains("WITHOUT ROWID"));
        assert!(sql.contains("COLLATE BINARY"));
    }
    assert_eq!(
            definitions.get("reference_selection").unwrap(),
            "CREATE INDEX reference_selection ON reference_rows(feature_id COLLATE BINARY, session_label COLLATE BINARY, available_ns DESC, event_ns DESC, source_row_id COLLATE BINARY ASC)"
        );
}

#[test]
fn stale_recovery_removes_only_valid_unlocked_product_scratch() {
    let base = TempDirBuilder::new()
        .prefix("lo2cin4bt-mdbv3-recovery-base-")
        .tempdir()
        .unwrap();
    let bundle_id = format!("mdbv3-sha256-{}", "a".repeat(64));
    let marker = serde_json::to_vec(&ScratchOwnerMarker {
        schema_version: SCRATCH_MARKER_SCHEMA.to_string(),
        cleanup_authority: SCRATCH_CLEANUP_AUTHORITY.to_string(),
        owner_token: "b".repeat(64),
        bundle_id,
    })
    .unwrap();
    let stale = base.path().join(format!("{SCRATCH_PREFIX}stale"));
    std::fs::create_dir(&stale).unwrap();
    std::fs::write(stale.join("owner.marker"), &marker).unwrap();
    std::fs::write(stale.join("owner.lock"), b"").unwrap();
    std::fs::write(stale.join("evidence.sqlite3"), b"stale").unwrap();

    let active = base.path().join(format!("{SCRATCH_PREFIX}active"));
    std::fs::create_dir(&active).unwrap();
    std::fs::write(active.join("owner.marker"), &marker).unwrap();
    let active_lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(active.join("owner.lock"))
        .unwrap();
    active_lock.lock_exclusive().unwrap();
    std::fs::write(active.join("evidence.sqlite3"), b"active").unwrap();

    let invalid = base.path().join(format!("{SCRATCH_PREFIX}invalid"));
    std::fs::create_dir(&invalid).unwrap();
    std::fs::write(invalid.join("external-sentinel"), b"keep").unwrap();
    let external_sentinel = base.path().join("external-sentinel");
    std::fs::write(&external_sentinel, b"keep").unwrap();

    assert_eq!(recover_stale_scratch(base.path()).unwrap(), 1);
    assert!(!stale.exists());
    assert!(active.exists());
    assert!(invalid.join("external-sentinel").exists());
    assert!(external_sentinel.exists());
    FileExt::unlock(&active_lock).unwrap();
}

#[test]
fn seal_staging_recovery_removes_stale_but_preserves_active_and_invalid() {
    let base = TempDirBuilder::new()
        .prefix("mdbv3-seal-recovery-")
        .tempdir()
        .unwrap();
    let make = |token_char: char| {
        let marker = serde_json::to_vec(&SealTransactionMarker {
            schema_version: SEAL_STAGING_MARKER_SCHEMA.to_string(),
            cleanup_authority: SCRATCH_CLEANUP_AUTHORITY.to_string(),
            owner_token: token_char.to_string().repeat(64),
            staging_name: format!("{SEAL_STAGING_PREFIX}{}", token_char.to_string().repeat(64)),
            final_name: None,
            phase: "initial".to_string(),
        })
        .unwrap();
        let path = base.path().join(format!(
            "{SEAL_STAGING_PREFIX}{}",
            token_char.to_string().repeat(64)
        ));
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join(STAGING_INITIAL_MARKER_NAME), &marker).unwrap();
        std::fs::create_dir(path.join("tables")).unwrap();
        std::fs::write(path.join("tables/evidence.parquet"), b"partial").unwrap();
        let sidecar = base.path().join(format!(
            "{SEAL_CONTROL_PREFIX}{}",
            token_char.to_string().repeat(64)
        ));
        std::fs::create_dir(&sidecar).unwrap();
        std::fs::write(sidecar.join(SEAL_INITIAL_MARKER_NAME), &marker).unwrap();
        std::fs::write(sidecar.join("owner.lock"), b"").unwrap();
        (path, sidecar)
    };
    let (stale, stale_sidecar) = make('c');
    let (active, active_sidecar) = make('e');
    let active_lock = OpenOptions::new()
        .read(true)
        .write(true)
        .open(active_sidecar.join("owner.lock"))
        .unwrap();
    active_lock.lock_exclusive().unwrap();
    let invalid = base.path().join(format!("{SEAL_STAGING_PREFIX}invalid"));
    std::fs::create_dir(&invalid).unwrap();
    std::fs::write(invalid.join("external-sentinel"), b"keep").unwrap();

    assert_eq!(recover_stale_seal_transactions(base.path(), 2).unwrap(), 1);
    assert!(!stale.exists());
    assert!(!stale_sidecar.exists());
    assert!(active.exists());
    assert!(active_sidecar.exists());
    assert!(invalid.join("external-sentinel").exists());
    FileExt::unlock(&active_lock).unwrap();
}

#[test]
fn concurrent_stale_scratch_recovery_is_idempotent() {
    let base = TempDirBuilder::new()
        .prefix("mdbv3-scratch-race-")
        .tempdir()
        .unwrap();
    let marker = serde_json::to_vec(&ScratchOwnerMarker {
        schema_version: SCRATCH_MARKER_SCHEMA.to_string(),
        cleanup_authority: SCRATCH_CLEANUP_AUTHORITY.to_string(),
        owner_token: "a".repeat(64),
        bundle_id: format!("mdbv3-sha256-{}", "f".repeat(64)),
    })
    .unwrap();
    let stale = base.path().join(format!("{SCRATCH_PREFIX}race"));
    std::fs::create_dir(&stale).unwrap();
    std::fs::write(stale.join("owner.marker"), marker).unwrap();
    std::fs::write(stale.join("owner.lock"), b"").unwrap();
    std::fs::write(stale.join("evidence.sqlite3"), b"stale").unwrap();

    let root = Arc::new(base.path().to_path_buf());
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let workers = (0..8)
        .map(|_| {
            let root = Arc::clone(&root);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                recover_stale_scratch(&root)
            })
        })
        .collect::<Vec<_>>();

    for worker in workers {
        worker.join().unwrap().unwrap();
    }
    assert!(!stale.exists());
}
