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

#[test]
fn h5_seal_sidecar_cleanup_and_cancel_drop_tolerate_concurrent_recovery() {
    let base = TempDirBuilder::new()
        .prefix("mdbv3-h5-sidecar-")
        .tempdir()
        .unwrap();
    let root = Arc::new(base.path().canonicalize().unwrap());

    // 1. Concurrent cancel/drop after ready.json + staging drop must never let
    //    recovery observe ready.json without staging ("ready transaction has
    //    neither staging nor final target").
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let recovery_root = Arc::clone(&root);
    let recovery_stop = Arc::clone(&stop);
    let recovery_worker = std::thread::spawn(move || -> Result<(), String> {
        while !recovery_stop.load(std::sync::atomic::Ordering::Relaxed) {
            recover_stale_seal_transactions(&recovery_root, 4)?;
        }
        recover_stale_seal_transactions(&recovery_root, 4)?;
        Ok(())
    });

    for iteration in 0..24u32 {
        let token = format!("{iteration:064x}");
        let staging_name = format!("{SEAL_STAGING_PREFIX}{token}");
        let staging_path = root.join(&staging_name);
        let control_path = root.join(format!("{SEAL_CONTROL_PREFIX}{token}"));
        let global_lock = lock_seal_global(&root).unwrap();
        std::fs::create_dir(&control_path).unwrap();
        let control_lock_path = control_path.join("owner.lock");
        let control_lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&control_lock_path)
            .unwrap();
        control_lock.lock_exclusive().unwrap();
        let initial_marker = SealTransactionMarker {
            schema_version: SEAL_STAGING_MARKER_SCHEMA.to_string(),
            cleanup_authority: SCRATCH_CLEANUP_AUTHORITY.to_string(),
            owner_token: token.clone(),
            staging_name: staging_name.clone(),
            final_name: None,
            phase: "initial".to_string(),
        };
        write_immutable_seal_marker(
            &control_path,
            SEAL_INITIAL_MARKER_NAME,
            SEAL_INITIAL_MARKER_TEMP_NAME,
            &initial_marker,
        )
        .unwrap();
        unlock_seal_global(global_lock).unwrap();
        // `sidecar` declared before `staging` -> `staging` drops first!
        let sidecar = SealSidecar {
            output_root: (*root).clone(),
            path: control_path.clone(),
            lock_path: control_lock_path,
            lock: Some(control_lock),
            recovery_required: false,
            cleaned_up: false,
        };
        std::fs::create_dir(&staging_path).unwrap();
        let staging = SealStagingGuard {
            path: staging_path,
            committed: false,
        };
        let ready_marker = SealTransactionMarker {
            schema_version: SEAL_STAGING_MARKER_SCHEMA.to_string(),
            cleanup_authority: SCRATCH_CLEANUP_AUTHORITY.to_string(),
            owner_token: token,
            staging_name,
            final_name: Some(format!("mdbv3-sha256-{}", "b".repeat(64))),
            phase: "ready_to_commit".to_string(),
        };
        write_immutable_seal_marker(
            &sidecar.path,
            SEAL_READY_MARKER_NAME,
            SEAL_READY_MARKER_TEMP_NAME,
            &ready_marker,
        )
        .unwrap();
        if iteration % 2 == 0 {
            // Normal cancel path: staging drops first, then sidecar drops.
            drop(staging);
            drop(sidecar);
        } else {
            // Committed cleanup path with already-absent temp markers.
            drop(staging);
            sidecar.cleanup().unwrap();
        }
        assert!(!control_path.exists());
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    recovery_worker.join().unwrap().unwrap();
}

#[test]
fn m7_concurrent_replay_scratch_lifecycle_and_recovery_are_race_free() {
    let base = TempDirBuilder::new()
        .prefix("mdbv3-m7-scratch-")
        .tempdir()
        .unwrap();
    let temp_root = Arc::new(base.path().canonicalize().unwrap());
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut recovery_handles = Vec::new();
    for _ in 0..3 {
        let root = Arc::clone(&temp_root);
        let stop_flag = Arc::clone(&stop);
        recovery_handles.push(std::thread::spawn(move || -> Result<(), String> {
            while !stop_flag.load(std::sync::atomic::Ordering::Relaxed) {
                recover_stale_scratch(&root)?;
            }
            recover_stale_scratch(&root)?;
            Ok(())
        }));
    }
    let mut worker_handles = Vec::new();
    for worker in 0..4u32 {
        let root = Arc::clone(&temp_root);
        worker_handles.push(std::thread::spawn(move || -> Result<(), String> {
            for iter in 0..16u32 {
                let global_lock = lock_scratch_global(&root)?;
                let (scratch, owner_lock) = {
                    let scratch = TempDirBuilder::new()
                        .prefix(SCRATCH_PREFIX)
                        .tempdir_in(&*root)
                        .map_err(|e| e.to_string())?;
                    let owner_lock = OpenOptions::new()
                        .read(true)
                        .write(true)
                        .create_new(true)
                        .open(scratch.path().join("owner.lock"))
                        .map_err(|e| e.to_string())?;
                    owner_lock.lock_exclusive().map_err(|e| e.to_string())?;
                    let marker = serde_json::to_vec(&ScratchOwnerMarker {
                        schema_version: SCRATCH_MARKER_SCHEMA.to_string(),
                        cleanup_authority: SCRATCH_CLEANUP_AUTHORITY.to_string(),
                        owner_token: format!("{:064x}", worker * 1000 + iter),
                        bundle_id: format!("mdbv3-sha256-{}", "a".repeat(64)),
                    })
                    .unwrap();
                    std::fs::write(scratch.path().join("owner.marker"), marker)
                        .map_err(|e| e.to_string())?;
                    (scratch, owner_lock)
                };
                unlock_scratch_global(global_lock)?;
                let guard = super::replay::ReplayScratchGuard::new(
                    (*root).clone(),
                    scratch,
                    owner_lock,
                );
                std::fs::write(guard.path().join("evidence.sqlite3"), b"data")
                    .map_err(|e| e.to_string())?;
                drop(guard);
            }
            Ok(())
        }));
    }
    for handle in worker_handles {
        handle.join().unwrap().unwrap();
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for handle in recovery_handles {
        handle.join().unwrap().unwrap();
    }
}

#[test]
fn h6_recompute_seal_hash_binds_optional_fields_and_preserves_legacy_hash() {
    const FIXTURE: &str = include_str!(
        "../../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
    );
    let base_manifest: MarketDataBundleV3 = serde_json::from_str(FIXTURE).unwrap();
    assert!(base_manifest.request_coverage_contract_version.is_none());
    assert!(base_manifest.tables.execution_rows.source_derivation_input.is_none());
    assert!(base_manifest.tables.execution_rows.stock_price_basis_policy.is_none());
    let legacy_hash = recompute_seal_hash(&base_manifest).unwrap();
    assert_eq!(legacy_hash, base_manifest.seal.content_hash);

    // 1. Adding/changing request_coverage_contract_version changes the seal hash.
    let mut with_coverage = base_manifest.clone();
    with_coverage.request_coverage_contract_version = Some("xm2c-1".to_string());
    let coverage_hash = recompute_seal_hash(&with_coverage).unwrap();
    assert_ne!(coverage_hash, legacy_hash);
    with_coverage.request_coverage_contract_version = Some("xm2c-2".to_string());
    assert_ne!(recompute_seal_hash(&with_coverage).unwrap(), coverage_hash);

    // 2. Adding/tampering source_derivation_input changes the seal hash.
    let mut with_derivation = base_manifest.clone();
    with_derivation.tables.execution_rows.source_derivation_input = Some(SourceDerivationInput {
        path: "execution/original.parquet".to_string(),
        sha256: "a".repeat(64),
    });
    let derivation_hash = recompute_seal_hash(&with_derivation).unwrap();
    assert_ne!(derivation_hash, legacy_hash);
    with_derivation
        .tables
        .execution_rows
        .source_derivation_input
        .as_mut()
        .unwrap()
        .sha256 = "b".repeat(64);
    assert_ne!(recompute_seal_hash(&with_derivation).unwrap(), derivation_hash);

    // 3. Adding/tampering stock_price_basis_policy changes the seal hash.
    let mut with_policy = base_manifest.clone();
    with_policy.tables.execution_rows.stock_price_basis_policy = Some(json!({
        "schema_version": "stock_price_basis_policy.v3",
        "execution_transform": "restore_historical_share_units",
        "basis_asof": "2025-01-01"
    }));
    let policy_hash = recompute_seal_hash(&with_policy).unwrap();
    assert_ne!(policy_hash, legacy_hash);
    with_policy.tables.execution_rows.stock_price_basis_policy = Some(json!({
        "schema_version": "stock_price_basis_policy.v3",
        "execution_transform": "restore_historical_share_units",
        "basis_asof": "2025-02-01"
    }));
    assert_ne!(recompute_seal_hash(&with_policy).unwrap(), policy_hash);
}

#[test]
fn m6_verify_derivation_input_enforces_containment_and_regular_file() {
    let root = TempDirBuilder::new()
        .prefix("mdbv3-m6-deriv-")
        .tempdir()
        .unwrap();
    let subdir = root.path().join("execution");
    std::fs::create_dir_all(&subdir).unwrap();
    let file_path = subdir.join("orig.parquet");
    std::fs::write(&file_path, b"parq-bytes").unwrap();
    let digest = sha256_file(&file_path).unwrap();

    let make_spec = |rel: &str| TableSpec {
        source_derivation_input: Some(SourceDerivationInput {
            path: rel.to_string(),
            sha256: digest.clone(),
        }),
        stock_price_basis_policy: Some(json!({
            "schema_version": "stock_price_basis_policy.v3",
            "execution_transform": "restore_historical_share_units"
        })),
        table_id: "cash_execution_evidence".to_string(),
        role: "cash_execution_evidence_v3".to_string(),
        transport: "parquet".to_string(),
        path: "execution/restored.parquet".to_string(),
        row_count: 1,
        ordered_fields: vec![],
        logical_rows_hash_algorithm: LOGICAL_ROW_HASH_ALGORITHM.to_string(),
        logical_rows_hash: "0".repeat(64),
    };

    assert!(
        super::stock_share_units::verify_derivation_input(root.path(), &make_spec("execution/orig.parquet"))
            .unwrap()
            .is_some()
    );
    assert!(
        super::stock_share_units::verify_derivation_input(root.path(), &make_spec(""))
            .is_err()
    );
    assert!(
        super::stock_share_units::verify_derivation_input(root.path(), &make_spec("execution"))
            .is_err()
    );
    assert!(
        super::stock_share_units::verify_derivation_input(root.path(), &make_spec("../escape.parquet"))
            .is_err()
    );
}

#[test]
fn m8_atomic_ingress_rejects_rootdir_prefix_and_m13_missing_lineage_returns_err() {
    let root = TempDirBuilder::new()
        .prefix("mdbv3-m8-desc-")
        .tempdir()
        .unwrap();
    let root_str = root.path().to_string_lossy().into_owned();
    let make_desc = |rel: &str| AtomicIngressArtifactDescriptor {
        artifact_root: root_str.clone(),
        artifact_relative_path: rel.to_string(),
        content_hash: "a".repeat(64),
        capability: json!({
            "ownership_token": "tok-1",
            "allocator_root": root_str,
            "artifact_relative_path": rel,
            "expected_hash": "a".repeat(64),
        }),
        metadata_accounting: AtomicIngressMetadataAccounting {
            reserved_rows: 1,
            reserved_encoded_bytes: 64,
            reservation_phase: "before_python_materialization".to_string(),
        },
        provider_id: Some("csv".to_string()),
        connector_id: "csv_rust_v1".to_string(),
        source_identity: json!({}),
        session_windows: vec![json!({"session_label": "2024-01-02"})],
        calendar_rules_version: "v1".to_string(),
        evidence_schema_version: None,
        feature_spec: None,
        request_coverage: None,
    };
    for bad in ["\\rooted.parquet", "/rooted.parquet", "C:drive_rel.parquet", ""] {
        let mut tokens = BTreeSet::new();
        let mut rows = 0usize;
        let mut bytes = 0usize;
        let err = super::atomic_ingress::validate_atomic_ingress_descriptor(
            &make_desc(bad),
            super::atomic_ingress::AtomicIngressArtifactRole::Execution,
            &mut tokens,
            &mut rows,
            &mut bytes,
        )
        .unwrap_err();
        assert!(err.contains("not contained"), "expected rejection for {bad:?}, got {err}");
    }

    // M8: validate_reference_ingress_artifact rejects non-string elements in `columns`
    // (previously silently dropped by `.filter_map(Value::as_str)`).
    let parquet_path = root.path().join("ref.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("feature_id", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
        Field::new(
            "event_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new(
            "available_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("source_session_label", DataType::Utf8, false),
        Field::new("source_row_id", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["f1"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["SYM"])) as ArrayRef,
            Arc::new(Float64Array::from(vec![1.0])) as ArrayRef,
            Arc::new(TimestampNanosecondArray::from(vec![1_700_000_000_000_000_000i64]).with_timezone("UTC")) as ArrayRef,
            Arc::new(TimestampNanosecondArray::from(vec![1_700_000_000_000_000_000i64]).with_timezone("UTC")) as ArrayRef,
            Arc::new(StringArray::from(vec!["2023-11-14"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["r1"])) as ArrayRef,
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(File::create(&parquet_path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let file_hash = sha256_file(&parquet_path).unwrap();
    let logical_hash =
        logical_record_batch_hash(&batch, super::ingress_validation::reference_ingress_logical_fields())
            .unwrap();
    let expected_columns = json!({
        "symbol": "symbol",
        "value": "value",
        "event_timestamp": "event_timestamp",
        "available_timestamp": "available_timestamp",
        "source_session_label": "source_session_label",
        "source_row_id": "source_row_id"
    });
    let expected_avail = json!({
        "model": "explicit_column",
        "lag": "PT0S",
        "lag_semantics": "not_applicable_explicit_column",
        "identity_component": "explicit_available_time",
        "event_time_field": "event_timestamp",
        "available_time_field": "available_timestamp"
    });
    let ref_metadata = json!({
        "source": {
            "kind": "local_file",
            "path": "src.csv",
            "event_time_column": "event_timestamp",
            "available_time_column": "available_timestamp"
        },
        "source_calendar_id": "XNYS",
        "timezone": "UTC",
        "columns": expected_columns,
        "availability_identity": expected_avail
    });
    let bad_input = ReferenceIngressValidationInput {
        schema_version: "reference_ingress_validation_request.v1".to_string(),
        connector_id: "csv_rust_v1".to_string(),
        expected_connector_id: "csv_rust_v1".to_string(),
        expected_provider_id: "csv".to_string(),
        expected_result_schema_version: "csv_market_data_ingress_result.v1".to_string(),
        expected_stream_role: "reference".to_string(),
        expected_feature_id: "f1".to_string(),
        expected_source_path: "src.csv".to_string(),
        expected_source_calendar_id: "XNYS".to_string(),
        expected_timezone: "UTC".to_string(),
        expected_columns,
        expected_availability_identity: expected_avail,
        result: json!({
            "schema_version": "csv_market_data_ingress_result.v1",
            "connector_id": "csv_rust_v1",
            "transport": "arrow_record_batch",
            "output_contract": "market_data_ingress_batch.v1",
            "ingress_path": parquet_path.to_string_lossy(),
            "ingress_artifact_hash": file_hash,
            "batch_count": 1,
            "row_count": 1,
            "batches": [{
                "schema_version": "market_data_ingress_batch.v1",
                "contract_id": "lo2cin4bt.market_data_ingress_batch.v1",
                "stream_role": "reference",
                "provider_id": "csv",
                "connector_id": "csv_rust_v1",
                "transport": "arrow_record_batch",
                "sequence": 0,
                "source_id": "f1",
                "row_count": 1,
                "source_hash": logical_hash,
                "reference_metadata": ref_metadata,
                "progress": {
                    "rows_completed_semantics": "batch_completed",
                    "rows_completed": 1,
                    "pages_completed": 1,
                    "source_unit_kind": "file_chunk",
                    "source_unit_ordinal": 1
                },
                "payload": {
                    "kind": "scalar_reference_rows",
                    "feature_id": "f1",
                    "columns": [
                        "feature_id", 999, "symbol", "value",
                        "event_timestamp", "available_timestamp",
                        "source_session_label", "source_row_id"
                    ]
                }
            }]
        }),
        batch_rows: 10,
    };
    assert_eq!(
        validate_reference_ingress_artifact(bad_input).unwrap_err(),
        "reference_ingress_batch_header_invalid"
    );

    // M13: apply_sealed_table_identities returns Err instead of panicking on
    // missing lineage.references or calendars entries.
    const FIXTURE: &str = include_str!(
        "../../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
    );
    let mut manifest: MarketDataBundleV3 = serde_json::from_str(FIXTURE).unwrap();
    let ref_key = manifest.tables.reference_rows.keys().next().unwrap().clone();
    manifest.lineage.references.remove(&ref_key);
    let mut reports = BTreeMap::new();
    reports.insert(
        format!("reference_rows.{ref_key}"),
        MarketDataTableReplayReport {
            table_id: format!("reference_rows.{ref_key}"),
            role: "reference_rows".to_string(),
            row_count: 1,
            row_group_count: 1,
            batch_count: 1,
            logical_rows_hash: "c".repeat(64),
        },
    );
    assert!(apply_sealed_table_identities(&mut manifest, &reports)
        .unwrap_err()
        .contains("reference lineage"));

    let mut manifest2: MarketDataBundleV3 = serde_json::from_str(FIXTURE).unwrap();
    let cal_key = manifest2.tables.session_windows.keys().next().unwrap().clone();
    manifest2.calendars.remove(&cal_key);
    let mut reports2 = BTreeMap::new();
    reports2.insert(
        format!("session_windows.{cal_key}"),
        MarketDataTableReplayReport {
            table_id: format!("session_windows.{cal_key}"),
            role: "session_windows".to_string(),
            row_count: 1,
            row_group_count: 1,
            batch_count: 1,
            logical_rows_hash: "d".repeat(64),
        },
    );
    assert!(apply_sealed_table_identities(&mut manifest2, &reports2)
        .unwrap_err()
        .contains("calendar"));
}
