from lian.utils.array import permutation, permutation_unique


def test_permutation_is_permutations_not_product():
    result = permutation([1, 2], 2)
    assert sorted(result) == [[1, 2], [2, 1]]


def test_permutation_unique_is_combinations():
    result = permutation_unique([0, 1, 2], 2)
    assert sorted(result) == [[0, 1], [0, 2], [1, 2]]
