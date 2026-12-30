defmodule MallaLru.BinarySize do
  @moduledoc """
  Estimates off-heap reference-counted binary byte sizes for ETS-stored terms.

  ETS tables store heap binaries (up to 64 bytes) inline, so `:ets.info(tab, :memory)`
  accounts for them automatically. Binaries and bitstrings larger than 64 bytes
  (`ProcBin`s) are stored off-heap and ETS reports only their 24-byte header/reference.

  When `track_binaries: true` is enabled on a cache instance, `MallaLru.BinarySize.of/1`
  sums the byte size of reachable off-heap binaries inside stored values so eviction
  respects real heap pressure without traversing ETS on every memory check.
  """

  @off_heap_threshold 64

  @doc """
  Returns the bytes of the off-heap binaries and bitstrings (`byte_size > 64`) that `term` keeps alive.

  A slice keeps alive the whole binary it was taken from, so that is what counts, once for
  all the slices of the same size of parent inside `term`. Store `:binary.copy/1` of a
  small slice to let go of a large parent.
  """
  @spec of(term()) :: non_neg_integer()
  def of(term), do: if(any?(term), do: sum(term), else: 0)

  # Most terms have no such binary, and finding that out needs no accumulator
  defp any?(bits) when is_bitstring(bits), do: byte_size(bits) > @off_heap_threshold
  defp any?([head | tail]), do: any?(head) or any?(tail)
  defp any?(tuple) when is_tuple(tuple), do: any_in_tuple?(tuple, tuple_size(tuple))
  defp any?(map) when is_map(map), do: any_in_pairs?(:maps.to_list(map))
  defp any?(_other), do: false

  defp any_in_pairs?([{key, val} | rest]), do: any?(key) or any?(val) or any_in_pairs?(rest)
  defp any_in_pairs?([]), do: false

  defp any_in_tuple?(_tuple, 0), do: false

  defp any_in_tuple?(tuple, index),
    do: any?(:erlang.element(index, tuple)) or any_in_tuple?(tuple, index - 1)

  defp sum(term) do
    {bytes, slices} = add(term, {0, %{}})
    Enum.reduce(slices, bytes, fn {parent, sliced}, acc -> acc + max(parent, sliced) end)
  end

  defp add(bits, {bytes, slices} = acc) when is_bitstring(bits) do
    size = byte_size(bits)

    if size > @off_heap_threshold do
      case if(is_binary(bits), do: :binary.referenced_byte_size(bits), else: size) do
        ^size -> {bytes + size, slices}
        parent -> {bytes, Map.update(slices, parent, size, &(&1 + size))}
      end
    else
      acc
    end
  end

  defp add([head | tail], acc), do: add(tail, add(head, acc))
  defp add(tuple, acc) when is_tuple(tuple), do: add_tuple(tuple, tuple_size(tuple), acc)

  defp add(map, acc) when is_map(map),
    do: :maps.fold(fn key, val, acc -> add(val, add(key, acc)) end, acc, map)

  defp add(_other, acc), do: acc

  defp add_tuple(_tuple, 0, acc), do: acc

  defp add_tuple(tuple, index, acc),
    do: add_tuple(tuple, index - 1, add(:erlang.element(index, tuple), acc))
end
