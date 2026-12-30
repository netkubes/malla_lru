defmodule MallaLru.BinarySizeTest do
  use ExUnit.Case, async: true

  alias MallaLru.BinarySize

  test "measures only binaries and bitstrings larger than 64 bytes" do
    assert BinarySize.of(:crypto.strong_rand_bytes(64)) == 0
    assert BinarySize.of("short") == 0
    assert BinarySize.of(<<1::size(512)>>) == 0

    assert BinarySize.of(:crypto.strong_rand_bytes(65)) == 65
    assert BinarySize.of(:crypto.strong_rand_bytes(1024)) == 1024
    assert BinarySize.of(<<0::size(520)>>) == 65
  end

  test "ignores primitives and small scalar terms" do
    for term <- [nil, :atom, 123, 3.14, self(), make_ref(), [], {}, %{}] do
      assert BinarySize.of(term) == 0
    end
  end

  test "sums binaries inside proper and improper lists, tuples, maps, and structs" do
    b1 = :crypto.strong_rand_bytes(100)
    b2 = :crypto.strong_rand_bytes(200)
    b3 = :crypto.strong_rand_bytes(300)
    small = :crypto.strong_rand_bytes(32)

    assert BinarySize.of([b1, small, [b2]]) == 300
    assert BinarySize.of([b1 | b2]) == 300
    assert BinarySize.of({b1, {small, b2}, b3}) == 600
    assert BinarySize.of(%{b1 => b2, :k => [small, b3]}) == 600
    assert BinarySize.of(%URI{host: b1, path: b2}) == 300
  end
end
