// Reuse the established sealed source fixture and public service boundary.
include!("v230_phase4_source_domain_computed_fields_red.rs");

#[test]
fn internal_projection_metadata_does_not_reserve_user_eligible_field() {
    let (_sealed_output, manifest, root) = seal_source_domain_fixture();
    let expected = execute_source_domain_single(&manifest, &root, source_domain_engine_request());
    for name in ["eligible", "_projection_eligible", "_projection_eligible_"] {
        let mut request = source_domain_engine_request();
        request["strategy"]["decision_plan"]["computed_fields"][0]["name"] = json!(name);
        request["strategy"]["decision_plan"]["selection"]["rank_by"] = json!(name);
        request["strategy"]["profile_contract"]["ranking_key"] = json!(name);
        let actual = execute_source_domain_single(&manifest, &root, rehash_engine_request(request));
        assert_eq!(
            july_fifth_score(&actual["results"][0]),
            july_fifth_score(&expected["results"][0])
        );
    }
}
