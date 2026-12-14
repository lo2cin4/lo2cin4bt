use super::*;

fn golden(third: &[f64]) -> CorrelationMatrix {
    let mut data = input();
    data.sources = vec![
        source("a", &[64., 48., 60., 75.], 86_400, 5000),
        source("b", &[64., 48., 48., 72.], 86_400, 2500),
        source("c", third, 86_400, 2500),
    ];
    run(data).correlation_matrix.unwrap()
}

fn check_grid(grid: &[Vec<Option<f64>>], upper: [f64; 3]) {
    let [ab, ac, bc] = upper;
    let expected = [[1., ab, ac], [ab, 1., bc], [ac, bc, 1.]];
    assert_eq!(grid.len(), 3);
    for (i, row) in grid.iter().enumerate() {
        assert_eq!(row.len(), 3);
        assert_eq!(row[i], Some(1.0));
        for (j, cell) in row.iter().enumerate() {
            assert_eq!(*cell, grid[j][i]);
            assert_abs_diff_eq!(cell.unwrap(), expected[i][j], epsilon = 1e-14);
        }
    }
}

#[test]
fn g17_composition_correlation_matrix() {
    // In quarters, A=(-1,1,1), B=(-1,0,2), C=-A. Center and multiply by 3:
    // (-4,2,2), (-4,-1,5), (4,-2,-2), squared lengths 24,42,24.
    // Ranks A=(1,2.5,2.5), B=(1,2,3), C=(3,1.5,1.5).
    let m = golden(&[64., 80., 60., 45.]);
    let p = 2. / 7_f64.sqrt();
    let s = 3_f64.sqrt() / 2.;
    check_grid(&m.pearson, [p, -1., -p]);
    check_grid(&m.spearman, [s, -1., -s]);
    // Drawdowns * 16 = (-4,-1,0), (-4,-4,0), (0,-4,-7).
    // Centered * 3 = (-7,2,5), (-4,-4,8), (11,-1,-10).
    check_grid(
        &m.drawdown,
        [
            5. / 52_f64.sqrt(),
            -43. / 1924_f64.sqrt(),
            -5. / 37_f64.sqrt(),
        ],
    );
    assert_eq!((m.overlap_return_count, m.valid_pair_count), (3, 3));
    assert_abs_diff_eq!(
        m.average_pairwise_correlation.unwrap(),
        -1. / 3.,
        epsilon = 1e-14
    );
    let hi = m.max_pairwise_correlation.unwrap();
    let lo = m.min_pairwise_correlation.unwrap();
    assert_eq!((hi.left, hi.right, lo.left, lo.right), (0, 1, 0, 2));
    assert_abs_diff_eq!(hi.value, p, epsilon = 1e-14);
    assert_abs_diff_eq!(lo.value, -1., epsilon = 1e-14);
    // Weights 2:1:1 give (A+B)/4. Common variance divisors cancel.
    assert_abs_diff_eq!(
        m.diversification_ratio.unwrap(),
        (6. + 7_f64.sqrt()) / 19_f64.sqrt(),
        epsilon = 1e-14
    );
    assert_abs_diff_eq!(m.effective_strategy_count, 8. / 3., epsilon = 1e-14);
}

#[test]
fn g17_constant_member_excludes_undefined_pairs_and_diagonal() {
    let m = golden(&[64.; 4]);
    let p = 2. / 7_f64.sqrt();
    for (grid, expected) in [
        (&m.pearson, p),
        (&m.spearman, 3_f64.sqrt() / 2.),
        (&m.drawdown, 5. / 52_f64.sqrt()),
    ] {
        assert_eq!(grid[2], vec![None; 3]);
        for i in 0..2 {
            assert_eq!(grid[i][2], None);
            assert_eq!(grid[i][i], Some(1.));
            assert_abs_diff_eq!(grid[i][1 - i].unwrap(), expected, epsilon = 1e-14);
        }
    }
    assert_eq!(m.valid_pair_count, 1);
    assert_abs_diff_eq!(m.average_pairwise_correlation.unwrap(), p, epsilon = 1e-14);
    assert_abs_diff_eq!(
        m.diversification_ratio.unwrap(),
        (4. + 7_f64.sqrt()) / 39_f64.sqrt(),
        epsilon = 1e-14
    );
    assert!(correlation(&[0.1; 3], &[1., 2., 3.]).is_none());
}

#[test]
fn g17_insufficient_overlap_and_zero_portfolio_volatility() {
    for len in [2, 4] {
        let mut data = input();
        data.sources = vec![
            source("a", &[64., 48., 60., 75.][..len], 86_400, 5000),
            source("b", &[64., 80., 60., 45.][..len], 86_400, 5000),
        ];
        let m = run(data).correlation_matrix.unwrap();
        assert_eq!(m.overlap_return_count, len - 1);
        assert!(m.diversification_ratio.is_none());
        if len == 2 {
            assert!(m.average_pairwise_correlation.is_none());
            assert!(m.max_pairwise_correlation.is_none() && m.min_pairwise_correlation.is_none());
            for grid in [&m.pearson, &m.spearman, &m.drawdown] {
                assert_eq!(grid, &vec![vec![None; 2]; 2]);
            }
        } else {
            assert_abs_diff_eq!(m.pearson[0][1].unwrap(), -1., epsilon = 1e-14);
        }
    }
}

#[test]
fn g17_daily_closes_use_only_complete_common_intervals() {
    let mut data = input();
    data.sources = vec![
        source("a", &[64., 90., 48., 59., 60., 66., 75., 99.], 43_200, 5000),
        source("b", &[64., 40., 48., 75., 48., 50., 72., 12.], 43_200, 5000),
    ];
    data.sources[1].observations.remove(0);
    let result = run(data);
    assert_eq!(result.correlations[0].sample_count, 6);
    let m = result.correlation_matrix.unwrap();
    // Only closes at days 1,2,3 remain. A is constant +25% over both days.
    assert_eq!(m.overlap_return_count, 2);
    assert_eq!(m.pearson[0], vec![None; 2]);
    assert_eq!(m.pearson[1][1], Some(1.0));
    assert_eq!(m.drawdown[0][0], None);
    assert_abs_diff_eq!(m.diversification_ratio.unwrap(), 1., epsilon = 1e-14);
}
