defmodule KafkaEx.Messages.FetchTest do
  use ExUnit.Case, async: true

  alias KafkaEx.Messages.Fetch
  alias KafkaEx.Messages.Fetch.Record

  describe "Fetch.build/1" do
    test "builds a fetch result with required fields" do
      records = [
        Record.build(offset: 0, key: "key1", value: "value1"),
        Record.build(offset: 1, key: "key2", value: "value2")
      ]

      fetch =
        Fetch.build(
          topic: "test_topic",
          partition: 0,
          records: records,
          high_watermark: 10
        )

      assert fetch.topic == "test_topic"
      assert fetch.partition == 0
      assert length(fetch.records) == 2
      assert fetch.high_watermark == 10
      assert fetch.last_offset == 1
    end

    test "computes last_offset from records" do
      records = [
        Record.build(offset: 5, value: "value1"),
        Record.build(offset: 10, value: "value2"),
        Record.build(offset: 7, value: "value3")
      ]

      fetch =
        Fetch.build(
          topic: "test_topic",
          partition: 0,
          records: records,
          high_watermark: 20
        )

      assert fetch.last_offset == 10
    end

    test "sets last_offset to nil when no records" do
      fetch =
        Fetch.build(
          topic: "test_topic",
          partition: 0,
          records: [],
          high_watermark: 0
        )

      assert fetch.last_offset == nil
    end

    test "accepts optional fields" do
      fetch =
        Fetch.build(
          topic: "test_topic",
          partition: 0,
          records: [],
          high_watermark: 100,
          last_stable_offset: 95,
          log_start_offset: 50,
          preferred_read_replica: 2,
          throttle_time_ms: 10,
          aborted_transactions: [%{producer_id: 1, first_offset: 60}]
        )

      assert fetch.last_stable_offset == 95
      assert fetch.log_start_offset == 50
      assert fetch.preferred_read_replica == 2
      assert fetch.throttle_time_ms == 10
      assert fetch.aborted_transactions == [%{producer_id: 1, first_offset: 60}]
    end
  end

  describe "Fetch.empty?/1" do
    test "returns true for empty records" do
      fetch =
        Fetch.build(
          topic: "test_topic",
          partition: 0,
          records: [],
          high_watermark: 0
        )

      assert Fetch.empty?(fetch) == true
    end

    test "returns false for non-empty records" do
      fetch =
        Fetch.build(
          topic: "test_topic",
          partition: 0,
          records: [Record.build(offset: 0, value: "test")],
          high_watermark: 1
        )

      assert Fetch.empty?(fetch) == false
    end
  end

  describe "Fetch.record_count/1" do
    test "returns count of records" do
      records = [
        Record.build(offset: 0, value: "value1"),
        Record.build(offset: 1, value: "value2"),
        Record.build(offset: 2, value: "value3")
      ]

      fetch =
        Fetch.build(
          topic: "test_topic",
          partition: 0,
          records: records,
          high_watermark: 10
        )

      assert Fetch.record_count(fetch) == 3
    end
  end

  describe "Fetch.next_offset/1" do
    test "returns last_offset + 1 when records exist" do
      fetch =
        Fetch.build(
          topic: "test_topic",
          partition: 0,
          records: [Record.build(offset: 5, value: "test")],
          high_watermark: 10
        )

      assert Fetch.next_offset(fetch) == 6
    end

    test "returns high_watermark when no records and no next_offset (caught up)" do
      fetch =
        Fetch.build(
          topic: "test_topic",
          partition: 0,
          records: [],
          high_watermark: 10
        )

      assert Fetch.next_offset(fetch) == 10
    end

    test "prefers next_offset so control/aborted-only batches advance instead of skipping to high_watermark" do
      # The fetch landed on a batch covering offset 41 whose records were all
      # filtered out (control batch). next_offset (from raw batch metadata) is 42;
      # returning high_watermark (100) here would silently skip offsets 42..99.
      fetch =
        Fetch.build(
          topic: "test_topic",
          partition: 0,
          records: [],
          high_watermark: 100,
          next_offset: 42
        )

      assert Fetch.next_offset(fetch) == 42
    end
  end

  describe "Fetch.filter_from_offset/2" do
    test "filters out records before the requested offset" do
      records = Enum.map(0..9, fn i -> Record.build(offset: i, value: "msg-#{i}") end)
      fetch = Fetch.build(topic: "test_topic", partition: 0, records: records, high_watermark: 20)

      filtered = Fetch.filter_from_offset(fetch, 5)

      assert length(filtered.records) == 5
      assert hd(filtered.records).offset == 5
      assert List.last(filtered.records).offset == 9
      assert filtered.last_offset == 9
    end

    test "keeps all records when offset matches batch start" do
      records = Enum.map(0..4, fn i -> Record.build(offset: i, value: "msg-#{i}") end)
      fetch = Fetch.build(topic: "test_topic", partition: 0, records: records, high_watermark: 10)

      filtered = Fetch.filter_from_offset(fetch, 0)

      assert length(filtered.records) == 5
      assert filtered.last_offset == 4
    end

    test "returns empty records when offset is past all records" do
      records = Enum.map(0..4, fn i -> Record.build(offset: i, value: "msg-#{i}") end)
      fetch = Fetch.build(topic: "test_topic", partition: 0, records: records, high_watermark: 10)

      filtered = Fetch.filter_from_offset(fetch, 10)

      assert filtered.records == []
      assert filtered.last_offset == nil
    end

    test "keeps the order of the records it keeps and takes the highest offset, not the last" do
      records = Enum.map([5, 3, 8, 6], &Record.build(offset: &1, value: "v"))
      fetch = Fetch.build(topic: "t", partition: 0, records: records, high_watermark: 10)

      filtered = Fetch.filter_from_offset(fetch, 5)

      assert Enum.map(filtered.records, & &1.offset) == [5, 8, 6]
      assert filtered.last_offset == 8
    end

    test "handles already empty records" do
      fetch = Fetch.build(topic: "test_topic", partition: 0, records: [], high_watermark: 10)
      filtered = Fetch.filter_from_offset(fetch, 5)

      assert filtered.records == []
      assert filtered.last_offset == nil
    end

    test "preserves non-record fields" do
      records = Enum.map(0..9, fn i -> Record.build(offset: i, value: "msg-#{i}") end)

      fetch =
        Fetch.build(
          topic: "test_topic",
          partition: 0,
          records: records,
          high_watermark: 20,
          throttle_time_ms: 5,
          last_stable_offset: 18,
          log_start_offset: 0
        )

      filtered = Fetch.filter_from_offset(fetch, 7)

      assert filtered.topic == "test_topic"
      assert filtered.partition == 0
      assert filtered.high_watermark == 20
      assert filtered.throttle_time_ms == 5
      assert filtered.last_stable_offset == 18
      assert filtered.log_start_offset == 0
    end
  end
end
