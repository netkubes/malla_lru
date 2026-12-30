defmodule MallaLru.Admission do
  @moduledoc """
  Lock-free 2-hash `:atomics` bitset doorkeeper for `admission: :two_hit`.

  Tracks whether a key has been seen recently using two independent 32-bit
  hashes mapped into an unsigned `:atomics` bit array. The first insertion
  attempt for an unseen key sets its bits and rejects admission (`false`);
  subsequent attempts for the same key see both bits set and admit (`true`).

  A filter that fills up starts to admit keys it has never seen. After `div(bits, 8)` new
  keys, when about one unseen key in twenty would pass, the caller that notices clears it.
  """

  import Bitwise, only: [band: 2, bor: 2, bsl: 2]

  defstruct [:atomics, :bits, :words, :reset_threshold]

  @type t :: %__MODULE__{
          atomics: :atomics.atomics_ref(),
          bits: pos_integer(),
          words: pos_integer(),
          reset_threshold: pos_integer()
        }

  @doc "Creates a new admission doorkeeper sized to at least `bits` bits (rounded up to 64-bit words)."
  @spec new(pos_integer()) :: t()
  def new(bits \\ 4_096) when is_integer(bits) and bits > 0 do
    words = max(div(bits + 63, 64), 1)
    # Slot 1 tracks approximate number of recorded bit insertions; slots 2..(words + 1) hold bits.
    atomics = :atomics.new(words + 1, signed: false)
    reset_threshold = max(div(bits, 8), 1)

    %__MODULE__{
      atomics: atomics,
      bits: bits,
      words: words,
      reset_threshold: reset_threshold
    }
  end

  @doc """
  Records `key` in the doorkeeper and returns `true` if it had already been seen.

  When `false` is returned, one or both hash bits were newly set, meaning the caller
  should reject inserting `key` on this first sighting to protect hot entries against
  one-hit scan pollution.
  """
  @spec admit?(t(), term()) :: boolean()
  def admit?(%__MODULE__{atomics: atomics, bits: bits} = filter, key) do
    if needs_reset?(filter), do: reset(filter)

    b1 = :erlang.phash2(key, bits)
    b2 = :erlang.phash2({:malla_lru_dk, key}, bits)

    was_set1 = test_and_set_bit(atomics, div(b1, 64) + 2, bsl(1, rem(b1, 64)))
    was_set2 = test_and_set_bit(atomics, div(b2, 64) + 2, bsl(1, rem(b2, 64)))

    if was_set1 and was_set2 do
      true
    else
      :atomics.add(atomics, 1, 1)
      false
    end
  end

  # Taking the count to zero first leaves one caller to clear the bits
  defp reset(%__MODULE__{atomics: atomics} = filter) do
    count = :atomics.get(atomics, 1)

    if needs_reset?(filter) and :atomics.compare_exchange(atomics, 1, count, 0) == :ok,
      do: clear(filter)
  end

  @doc "Returns `true` when enough new keys were recorded for the filter to be cleared."
  @spec needs_reset?(t()) :: boolean()
  def needs_reset?(%__MODULE__{atomics: atomics, reset_threshold: threshold}) do
    :atomics.get(atomics, 1) >= threshold
  end

  @doc "Clears all bits and resets the insertion counter to zero."
  @spec clear(t()) :: :ok
  def clear(%__MODULE__{atomics: atomics, words: words}) do
    for idx <- 1..(words + 1) do
      :atomics.put(atomics, idx, 0)
    end

    :ok
  end

  @doc "Returns the native memory size in bytes allocated for the `:atomics` bitset."
  @spec size_bytes(t()) :: non_neg_integer()
  def size_bytes(%__MODULE__{words: words}), do: (words + 1) * 8

  defp test_and_set_bit(atomics, slot, mask) do
    do_test_and_set(atomics, slot, :atomics.get(atomics, slot), mask)
  end

  defp do_test_and_set(_atomics, _slot, cur, mask) when band(cur, mask) != 0, do: true

  defp do_test_and_set(atomics, slot, cur, mask) do
    case :atomics.compare_exchange(atomics, slot, cur, bor(cur, mask)) do
      :ok -> false
      actual -> do_test_and_set(atomics, slot, actual, mask)
    end
  end
end
