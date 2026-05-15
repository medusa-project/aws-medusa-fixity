require 'test_helper'

class TestFixity < Minitest::Test
  Config.load_and_set_settings(Config.setting_files("#{ENV['RUBY_HOME']}/config", 'test'))

  def setup
    @mock_s3 = mock()
    @mock_dynamodb = mock()
    @mock_medusa_sqs = mock()
    @fixity = Fixity.new(@mock_s3, @mock_dynamodb, @mock_medusa_sqs)
  end

  def teardown
    File.truncate('logs/fixity.log', 0)
  end

  def test_run_fixity
    key = { Settings.aws.dynamodb.s3_key => '123/test.txt' }
    checksum = 'ff7757c0f8c39477085a65bcc5fed67e'
    table_name = Settings.aws.dynamodb.fixity_table_name
    query_args_verification = []
    items = [{ Settings.aws.dynamodb.s3_key => '123/test.txt', Settings.aws.dynamodb.file_id => '123',
               Settings.aws.dynamodb.initial_checksum => checksum, Settings.aws.dynamodb.file_size => 123_456 }]
    mock_query_resp = mock()
    @mock_dynamodb.expects(:query_with_index).with(table_name,
                                                   Settings.aws.dynamodb.index_name,
                                                   1,
                                                   { ':ready' => Settings.aws.dynamodb.true },
                                                   "#{Settings.aws.dynamodb.fixity_ready} = :ready").returns(mock_query_resp)
    mock_query_resp.expects(:nil?).returns(false)
    mock_query_resp.expects(:items).returns(items)
    mock_query_resp.expects(:items).returns(items)
    expr_attr_values = {
      ':fixity_status' => Settings.aws.dynamodb.calculating,
      ':timestamp' => Time.new(2).getutc.iso8601(3)
    }
    update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp "\
                  "REMOVE #{Settings.aws.dynamodb.fixity_ready}"
    @mock_dynamodb.expects(:update_item).with(table_name, key, expr_attr_values, update_expr, 'ALL_NEW')
    object_part = mock()
    object_part.expects(:body).returns(IO.new(IO.sysopen("#{ENV['RUBY_HOME']}/.ruby-version", 'r'), 'r'))
    @mock_s3.expects(:get_object_with_byte_range).with(Settings.aws.s3.backup_bucket, '123/test.txt', 'bytes=0-16777216').returns(object_part)

    expr_attr_values = {
      ':fixity_status' => Settings.aws.dynamodb.done,
      ':fixity_outcome' => Settings.aws.dynamodb.match,
      ':calculated_checksum' => checksum,
      ':timestamp' => Time.new(2).getutc.iso8601(3)
    }
    update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
                      "#{Settings.aws.dynamodb.fixity_outcome} = :fixity_outcome, " \
                      "#{Settings.aws.dynamodb.calculated_checksum} = :calculated_checksum, " \
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp"
    @mock_dynamodb.expects(:update_item).with(table_name, key, expr_attr_values, update_expr)
    file_id = 123
    @mock_medusa_sqs.expects(:send_medusa_message).with(file_id, checksum, true, Settings.aws.sqs.success)
    Time.stubs(:now).returns(Time.new(2))

    @fixity.run_fixity
  end

  def test_run_fixity_batch
    table_name = Settings.aws.dynamodb.fixity_table_name
    checksum = 'ff7757c0f8c39477085a65bcc5fed67e'
    mismatch_checksum = '12345678901234567890123456789012'

    # Test item 1 info
    key1 = '123/test.tst'
    dynamodb_key1 = { Settings.aws.dynamodb.s3_key => key1 }
    file_id1 = '123'

    # Test item 2 info
    key2 = '456/test.txt'
    dynamodb_key2 = { Settings.aws.dynamodb.s3_key => key2 }
    file_id2 = '456'
    # Query items with fixity_ready true to be processed
    mock_query_resp = mock()
    expr_attr_vals = { ':ready' => Settings.aws.dynamodb.true }
    key_cond_expr = "#{Settings.aws.dynamodb.fixity_ready} = :ready"
    @mock_dynamodb.expects(:query_with_index).with(table_name, Settings.aws.dynamodb.index_name, 25, expr_attr_vals, key_cond_expr).returns(mock_query_resp)
    items = [{ Settings.aws.dynamodb.s3_key => key1, Settings.aws.dynamodb.file_id => file_id1,
               Settings.aws.dynamodb.initial_checksum => checksum, Settings.aws.dynamodb.file_size => 123_456,
               Settings.aws.dynamodb.fixity_ready => Settings.aws.dynamodb.true },
             { Settings.aws.dynamodb.s3_key => key2, Settings.aws.dynamodb.file_id => file_id2,
               Settings.aws.dynamodb.initial_checksum => mismatch_checksum, Settings.aws.dynamodb.file_size => 456_789,
               Settings.aws.dynamodb.fixity_ready => Settings.aws.dynamodb.true }]
    mock_query_resp.expects(:nil?).returns(false)
    mock_query_resp.expects(:empty?).returns(false)
    mock_query_resp.expects(:items).returns(items)
    mock_query_resp.expects(:items).returns(items)

    # Batch write items output
    update_fixity_batch = [[{ put_request: { item: { Settings.aws.dynamodb.s3_key => key1,
                                                     Settings.aws.dynamodb.file_id => file_id1,
                                                     Settings.aws.dynamodb.initial_checksum => checksum,
                                                     Settings.aws.dynamodb.file_size => 123_456,
                                                     Settings.aws.dynamodb.last_updated => Time.new(2).getutc.iso8601(3),
                                                     Settings.aws.dynamodb.fixity_status => Settings.aws.dynamodb.calculating } } },
                            { put_request: { item: { Settings.aws.dynamodb.s3_key => key2,
                                                     Settings.aws.dynamodb.file_id => file_id2,
                                                     Settings.aws.dynamodb.initial_checksum => mismatch_checksum,
                                                     Settings.aws.dynamodb.file_size => 456_789,
                                                     Settings.aws.dynamodb.last_updated => Time.new(2).getutc.iso8601(3),
                                                     Settings.aws.dynamodb.fixity_status => Settings.aws.dynamodb.calculating } } }]]
    @mock_dynamodb.expects(:batch_write_items).with(Settings.aws.dynamodb.fixity_table_name, update_fixity_batch)

    # Setup S3 mock calculating checksums
    object_part = mock()

    # Test item 1
    object_part.expects(:body).returns(IO.new(IO.sysopen("#{ENV['RUBY_HOME']}/.ruby-version", 'r'), 'r'))
    @mock_s3.expects(:get_object_with_byte_range).with(Settings.aws.s3.backup_bucket, key1, 'bytes=0-16777216').returns(object_part)
    fixity_match_expr_attr_values = {
      ':fixity_status' => Settings.aws.dynamodb.done,
      ':fixity_outcome' => Settings.aws.dynamodb.match,
      ':calculated_checksum' => checksum,
      ':timestamp' => Time.new(2).getutc.iso8601(3)
    }
    fixity_match_update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
                      "#{Settings.aws.dynamodb.fixity_outcome} = :fixity_outcome, " \
                      "#{Settings.aws.dynamodb.calculated_checksum} = :calculated_checksum, " \
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp"
    @mock_dynamodb.expects(:update_item).with(table_name, dynamodb_key1, fixity_match_expr_attr_values, fixity_match_update_expr)
    @mock_medusa_sqs.expects(:send_medusa_message).with(file_id1.to_i, checksum, true, Settings.aws.sqs.success)

    # Test item 2
    fixity_mismatch_expr_attr_values = {
      ':mismatch' => Settings.aws.dynamodb.true,
      ':fixity_status' => Settings.aws.dynamodb.done,
      ':fixity_outcome' => Settings.aws.dynamodb.mismatch,
      ':calculated_checksum' => checksum,
      ':timestamp' => Time.new(2).getutc.iso8601(3)
    }
    fixity_mismatch_update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
                      "#{Settings.aws.dynamodb.fixity_outcome} = :fixity_outcome, " \
                      "#{Settings.aws.dynamodb.calculated_checksum} = :calculated_checksum, " \
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp, " \
                      "#{Settings.aws.dynamodb.mismatch} = :mismatch"
    object_part.expects(:body).returns(IO.new(IO.sysopen("#{ENV['RUBY_HOME']}/.ruby-version", 'r'), 'r'))
    @mock_s3.expects(:get_object_with_byte_range).with(Settings.aws.s3.backup_bucket, key2, 'bytes=0-16777216').returns(object_part)
    @mock_dynamodb.expects(:update_item).with(table_name, dynamodb_key2, fixity_mismatch_expr_attr_values, fixity_mismatch_update_expr)
    @mock_medusa_sqs.expects(:send_medusa_message).with(file_id2.to_i, checksum, true, Settings.aws.sqs.success)
    Time.stubs(:now).returns(Time.new(2))

    @fixity.run_fixity_batch
  end
  #TODO: Fix this test
  # def test_run_fixity_from_csv
  #   table_name = Settings.aws.dynamodb.fixity_table_name
  #   checksum = 'ff7757c0f8c39477085a65bcc5fed67e'
  #   mismatch_checksum = '12345678901234567890123456789012'
  #   file_id1 = '1'
  #   key1 = '1/2/3/test'
  #   dynamodb_key1 = { Settings.aws.dynamodb.s3_key => key1 }
  #   file_id2 = '2'
  #   key2 = '4/5/6/test1'
  #   dynamodb_key2 = { Settings.aws.dynamodb.s3_key => key2 }
  #   file_id3 = '3'
  #   key3 = '1/2/3/test3'
  #   dynamodb_key3 = { Settings.aws.dynamodb.s3_key => key3 }
  #   fixity_ready_expr_attr_values = {
  #     ':fixity_status' => Settings.aws.dynamodb.calculating,
  #     ':timestamp' => Time.new(2).getutc.iso8601(3)
  #   }
  #   fixity_ready_update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
  #                     "#{Settings.aws.dynamodb.last_updated} = :timestamp "\
  #                 "REMOVE #{Settings.aws.dynamodb.fixity_ready}"
  #   mock_resp = mock()
  #   items1 = [{ Settings.aws.dynamodb.file_id => file_id1, Settings.aws.dynamodb.file_size => 1234,
  #               Settings.aws.dynamodb.initial_checksum => checksum }]
  #   items2 = [{ Settings.aws.dynamodb.file_id => file_id2, Settings.aws.dynamodb.file_size => 2345,
  #               Settings.aws.dynamodb.initial_checksum => checksum }]
  #   items3 = [{ Settings.aws.dynamodb.file_id => file_id3, Settings.aws.dynamodb.file_size => 3456,
  #               Settings.aws.dynamodb.initial_checksum => mismatch_checksum }]
  #
  #   # Test Item 1
  #   @mock_dynamodb.expects(:update_item).with(table_name, dynamodb_key1, fixity_ready_expr_attr_values, fixity_ready_update_expr, 'ALL_NEW').returns(mock_resp)
  #   mock_resp.expects(:items).returns(items1).times(3)
  #   object_part = mock()
  #   object_part.expects(:body).returns(IO.new(IO.sysopen("#{ENV['RUBY_HOME']}/.ruby-version", 'r'), 'r'))
  #   @mock_s3.expects(:get_object_with_byte_range).with(Settings.aws.s3.backup_bucket, key1, 'bytes=0-16777216').returns(object_part)
  #   fixity_match_expr_attr_values = {
  #     ':fixity_status' => Settings.aws.dynamodb.done,
  #     ':fixity_outcome' => Settings.aws.dynamodb.match,
  #     ':calculated_checksum' => checksum,
  #     ':timestamp' => Time.new(2).getutc.iso8601(3)
  #   }
  #   fixity_match_update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
  #                     "#{Settings.aws.dynamodb.fixity_outcome} = :fixity_outcome, " \
  #                     "#{Settings.aws.dynamodb.calculated_checksum} = :calculated_checksum, " \
  #                     "#{Settings.aws.dynamodb.last_updated} = :timestamp"
  #   @mock_dynamodb.expects(:update_item).with(table_name, dynamodb_key1, fixity_match_expr_attr_values, fixity_match_update_expr)
  #   @mock_medusa_sqs.expects(:send_medusa_message).with(file_id1.to_i, checksum, true, Settings.aws.sqs.success)
  #
  #   # Test Item 2
  #   @mock_dynamodb.expects(:update_item).with(table_name, dynamodb_key2, fixity_ready_expr_attr_values, fixity_ready_update_expr, 'ALL_NEW').returns(mock_resp)
  #   mock_resp.expects(:items).returns(items2).times(3)
  #   object_part.expects(:body).returns(IO.new(IO.sysopen("#{ENV['RUBY_HOME']}/.ruby-version", 'r'), 'r'))
  #   @mock_s3.expects(:get_object_with_byte_range).with(Settings.aws.s3.backup_bucket, key2, 'bytes=0-16777216').returns(object_part)
  #   @mock_dynamodb.expects(:update_item).with(table_name, dynamodb_key2, fixity_match_expr_attr_values, fixity_match_update_expr)
  #   @mock_medusa_sqs.expects(:send_medusa_message).with(file_id2.to_i, checksum, true, Settings.aws.sqs.success)
  #
  #   # Test Item 3
  #   @mock_dynamodb.expects(:update_item).with(table_name, dynamodb_key3, fixity_ready_expr_attr_values, fixity_ready_update_expr, 'ALL_NEW').returns(mock_resp)
  #   mock_resp.expects(:items).returns(items3).times(3)
  #   object_part.expects(:body).returns(IO.new(IO.sysopen("#{ENV['RUBY_HOME']}/.ruby-version", 'r'), 'r'))
  #   @mock_s3.expects(:get_object_with_byte_range).with(Settings.aws.s3.backup_bucket, key3, 'bytes=0-16777216').returns(object_part)
  #   fixity_mismatch_expr_attr_values = {
  #     ':mismatch' => Settings.aws.dynamodb.true,
  #     ':fixity_status' => Settings.aws.dynamodb.done,
  #     ':fixity_outcome' => Settings.aws.dynamodb.mismatch,
  #     ':calculated_checksum' => checksum,
  #     ':timestamp' => Time.new(2).getutc.iso8601(3)
  #   }
  #   fixity_mismatch_update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
  #                     "#{Settings.aws.dynamodb.fixity_outcome} = :fixity_outcome, " \
  #                     "#{Settings.aws.dynamodb.calculated_checksum} = :calculated_checksum, " \
  #                     "#{Settings.aws.dynamodb.last_updated} = :timestamp, " \
  #                     "#{Settings.aws.dynamodb.mismatch} = :mismatch"
  #   @mock_dynamodb.expects(:update_item).with(table_name, dynamodb_key3, fixity_mismatch_expr_attr_values, fixity_mismatch_update_expr)
  #   @mock_medusa_sqs.expects(:send_medusa_message).with(file_id3.to_i, checksum, true, Settings.aws.sqs.success)
  #
  #   # Run test
  #   Time.stubs(:now).returns(Time.new(2))
  #
  #   @fixity.run_fixity_from_csv('test/test-fixity.csv')
  # end

  def test_get_fixity_item
    item = { 'TestItem' => 'TestValue' }
    query_resp = Object.new
    def query_resp.items = [{ 'TestItem' => 'TestValue' }]
    def query_resp.empty? = false
    expr_attr_vals = { ':ready' => Settings.aws.dynamodb.true }
    key_cond_expr = "#{Settings.aws.dynamodb.fixity_ready} = :ready"
    @mock_dynamodb.expects(:query_with_index).with(Settings.aws.dynamodb.fixity_table_name, Settings.aws.dynamodb.index_name, 1, expr_attr_vals, key_cond_expr).returns(query_resp)
    resp = @fixity.get_fixity_item
    assert_equal(item, resp)
  end

  def test_get_fixity_item_returns_nil_if_empty_or_nil
    query_resp = Object.new
    def query_resp.items = []
    def query_resp.empty? = true
    expr_attr_vals = { ':ready' => Settings.aws.dynamodb.true }
    key_cond_expr = "#{Settings.aws.dynamodb.fixity_ready} = :ready"
    args_verification = []
    @mock_dynamodb.expects(:query_with_index).with(Settings.aws.dynamodb.fixity_table_name, Settings.aws.dynamodb.index_name, 1, expr_attr_vals, key_cond_expr)
    resp = @fixity.get_fixity_item
    assert_nil(resp)
    @mock_dynamodb.expects(:query_with_index).with(Settings.aws.dynamodb.fixity_table_name, Settings.aws.dynamodb.index_name, 1, expr_attr_vals, key_cond_expr).returns(query_resp)
    resp = @fixity.get_fixity_item
    assert_nil(resp)
  end

  def test_get_fixity_batch
    table_name = Settings.aws.dynamodb.fixity_table_name
    index_name = Settings.aws.dynamodb.index_name
    limit = 25
    expr_attr_vals = { ':ready' => Settings.aws.dynamodb.true }
    key_cond_expr = "#{Settings.aws.dynamodb.fixity_ready} = :ready"
    item_array = [{ 'TestItem' => 'TestValue' }, { 'TestItem1' => 'TestValue1' }]
    query_resp = Object.new
    def query_resp.items = [{ 'TestItem' => 'TestValue' }, { 'TestItem1' => 'TestValue1' }]
    def query_resp.empty? = false
    @mock_dynamodb.expects(:query_with_index).with(table_name, index_name, limit, expr_attr_vals, key_cond_expr).returns(query_resp)
    resp = @fixity.get_fixity_batch
    assert_equal(item_array, resp)
  end

  def test_get_fixity_batch_returns_nil_if_empty_or_nil
    query_resp = Object.new
    def query_resp.items = [{ 'TestItem' => 'TestValue' }]
    def query_resp.empty? = true
    query_resp_empty = Object.new
    def query_resp_empty.items = []
    def query_resp_empty.empty? = false
    table_name = Settings.aws.dynamodb.fixity_table_name
    index_name = Settings.aws.dynamodb.index_name
    limit = 25
    expr_attr_vals = { ':ready' => Settings.aws.dynamodb.true }
    key_cond_expr = "#{Settings.aws.dynamodb.fixity_ready} = :ready"
    args_verification = [table_name, index_name, limit, expr_attr_vals, key_cond_expr]
    @mock_dynamodb.expects(:query_with_index).with(table_name, index_name, limit, expr_attr_vals, key_cond_expr)
    resp = @fixity.get_fixity_batch
    assert_nil(resp)
    @mock_dynamodb.expects(:query_with_index).with(table_name, index_name, limit, expr_attr_vals, key_cond_expr).returns(query_resp)
    resp = @fixity.get_fixity_batch
    assert_nil(resp)
    @mock_dynamodb.expects(:query_with_index).with(table_name, index_name, limit, expr_attr_vals, key_cond_expr).returns(query_resp_empty)
    resp = @fixity.get_fixity_batch
    assert_nil(resp)
  end

  def test_get_update_fixity_ready_batch_returns_array_of_arrays
    fixity_batch = [{ Settings.aws.dynamodb.s3_key => '123/test.tst',
                      Settings.aws.dynamodb.last_updated => Time.new(0).getutc.iso8601(3),
                      Settings.aws.dynamodb.restoration_status => Settings.aws.dynamodb.completed,
                      Settings.aws.dynamodb.fixity_ready => Settings.aws.dynamodb.true },
                    { Settings.aws.dynamodb.s3_key => '456/test.tst',
                      Settings.aws.dynamodb.last_updated => Time.new(1).getutc.iso8601(3),
                      Settings.aws.dynamodb.restoration_status => Settings.aws.dynamodb.completed,
                      Settings.aws.dynamodb.fixity_ready => Settings.aws.dynamodb.true }]
    updated_batch = @fixity.get_update_fixity_ready_batch(fixity_batch)
    assert_instance_of(Array, updated_batch)
    assert_instance_of(Array, updated_batch[0])
  end

  def test_get_update_fixity_ready
    fixity_batch = [{ Settings.aws.dynamodb.s3_key => '123/test.tst',
                      Settings.aws.dynamodb.last_updated => Time.new(0).getutc.iso8601(3),
                      Settings.aws.dynamodb.restoration_status => Settings.aws.dynamodb.completed,
                      Settings.aws.dynamodb.fixity_ready => Settings.aws.dynamodb.true },
                    { Settings.aws.dynamodb.s3_key => '456/test.tst',
                      Settings.aws.dynamodb.last_updated => Time.new(1).getutc.iso8601(3),
                      Settings.aws.dynamodb.restoration_status => Settings.aws.dynamodb.completed,
                      Settings.aws.dynamodb.fixity_ready => Settings.aws.dynamodb.true }]
    expected_batch = [[{ put_request: { item: { Settings.aws.dynamodb.s3_key => '123/test.tst',
                                                Settings.aws.dynamodb.last_updated => Time.new(2).getutc.iso8601(3),
                                                Settings.aws.dynamodb.restoration_status => Settings.aws.dynamodb.completed,
                                                Settings.aws.dynamodb.fixity_status => Settings.aws.dynamodb.calculating } } },
                       { put_request: { item: { Settings.aws.dynamodb.s3_key => '456/test.tst',
                                                Settings.aws.dynamodb.last_updated => Time.new(2).getutc.iso8601(3),
                                                Settings.aws.dynamodb.restoration_status => Settings.aws.dynamodb.completed,
                                                Settings.aws.dynamodb.fixity_status => Settings.aws.dynamodb.calculating } } }]]

    Time.stubs(:now).returns(Time.new(2))
    updated_batch = @fixity.get_update_fixity_ready_batch(fixity_batch)
    assert_equal(expected_batch, updated_batch)
  end

  def test_update_fixity_ready_params
    test_key = '123/test.tst'
    table_name = Settings.aws.dynamodb.fixity_table_name
    key = { Settings.aws.dynamodb.s3_key => test_key }
    expr_attr_vals = { ':fixity_status' => Settings.aws.dynamodb.calculating,
                       ':timestamp' => Time.new(2).getutc.iso8601(3) }
    update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp "\
                  "REMOVE #{Settings.aws.dynamodb.fixity_ready}"
    @mock_dynamodb.expects(:update_item).with(table_name, key, expr_attr_vals, update_expr, 'ALL_NEW')
    Time.stubs(:now).returns(Time.new(2))

    @fixity.update_fixity_ready(test_key)
  end

  def test_calculate_checksum
    object_part = Object.new
    def object_part.body = IO.new(IO.sysopen("#{ENV['RUBY_HOME']}/.ruby-version", 'r'), 'r')
    test_key = '123/test.tst'
    file_size = 12_345
    @mock_s3.expects(:get_object_with_byte_range).with(Settings.aws.s3.backup_bucket, test_key, 'bytes=0-16777216').returns(object_part)
    checksum, error_message = @fixity.calculate_checksum(test_key, 123, file_size)
    assert_equal('ff7757c0f8c39477085a65bcc5fed67e', checksum)
    assert_nil(error_message)
  end

  def test_calculate_checksum_character_unescaping
    object_part = Object.new
    def object_part.body = IO.new(IO.sysopen("#{ENV['RUBY_HOME']}/.ruby-version", 'r'), 'r')
    test_key = '123/%7Etest.tst'
    test_key_unescaped = FixityUtils.unescape(test_key)
    file_size = 12_345
    range = 'bytes=0-16777216'
    args_verification = []
    @mock_s3.expects(:get_object_with_byte_range).with(Settings.aws.s3.backup_bucket, test_key_unescaped, range).returns(object_part)
    @fixity.calculate_checksum(test_key, 123, file_size)
  end

  def test_calculate_checksum_file_size_nil
    test_key = '123/%7Etest.tst'
    file_id = 123
    file_size = nil
    error_message_exp = "Error calculating md5 for object #{test_key} with ID #{file_id}: file size nil"
    checksum, error_message = @fixity.calculate_checksum(test_key, 123, file_size)
    assert_nil(checksum)
    assert_equal(error_message_exp, error_message)
  end

  def test_calculate_checksum_error
    test_key = '123/test.tst'
    file_size = 12_345
    range_verification = 'bytes=0-16777216'
    @mock_s3.expects(:get_object_with_byte_range).with(Settings.aws.s3.backup_bucket, test_key, range_verification)
    key = { Settings.aws.dynamodb.s3_key => test_key }
    expr_attr_names = { '#E' => Settings.aws.dynamodb.error }
    expr_attr_values = { ':error' => Settings.aws.dynamodb.true,
                         ':fixity_status' => Settings.aws.dynamodb.error,
                         ':timestamp' => Time.new(2).getutc.iso8601(3) }
    update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp, " \
                      '#E = :error'
    @mock_dynamodb.expects(:update_item_with_names).with(Settings.aws.dynamodb.fixity_table_name, key, expr_attr_names, expr_attr_values, update_expr)
    Time.stubs(:now).returns(Time.new(2))

    checksum, _error_message = @fixity.calculate_checksum(test_key, 123, file_size)
    assert_nil(checksum)
  end

  def test_handle_outcome_match
    initial_checksum = '12345678901234567890123456789012'
    calculated_checksum = '12345678901234567890123456789012'
    test_key = '123/test.tst'
    key = { Settings.aws.dynamodb.s3_key => test_key }
    expr_attr_values = {
      ':fixity_status' => Settings.aws.dynamodb.done,
      ':fixity_outcome' => Settings.aws.dynamodb.match,
      ':calculated_checksum' => calculated_checksum,
      ':timestamp' => Time.new(2).getutc.iso8601(3)
    }
    update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
                      "#{Settings.aws.dynamodb.fixity_outcome} = :fixity_outcome, " \
                      "#{Settings.aws.dynamodb.calculated_checksum} = :calculated_checksum, " \
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp"
    @mock_dynamodb.expects(:update_item).with(Settings.aws.dynamodb.fixity_table_name, key, expr_attr_values, update_expr)
    Time.stubs(:now).returns(Time.new(2))

    @fixity.handle_outcome(initial_checksum, calculated_checksum, test_key)
  end

  def test_handle_outcome_mismatch
    initial_checksum = '12345678901234567890123456789012'
    calculated_checksum = '23456789012345678901234567890123'
    test_key = '123/test.tst'
    key = { Settings.aws.dynamodb.s3_key => test_key }
    expr_attr_values = {
      ':mismatch' => Settings.aws.dynamodb.true,
      ':fixity_status' => Settings.aws.dynamodb.done,
      ':fixity_outcome' => Settings.aws.dynamodb.mismatch,
      ':calculated_checksum' => calculated_checksum,
      ':timestamp' => Time.new(2).getutc.iso8601(3)
    }
    update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
                      "#{Settings.aws.dynamodb.fixity_outcome} = :fixity_outcome, " \
                      "#{Settings.aws.dynamodb.calculated_checksum} = :calculated_checksum, " \
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp, " \
                      "#{Settings.aws.dynamodb.mismatch} = :mismatch"
    @mock_dynamodb.expects(:update_item).with(Settings.aws.dynamodb.fixity_table_name, key, expr_attr_values, update_expr)
    Time.stubs(:now).returns(Time.new(2))

    @fixity.handle_outcome(initial_checksum, calculated_checksum, test_key)
  end

  def test_update_fixity_match
    test_key = '123/test.tst'
    test_checksum = '12345678901234567890123456789012'
    key = { Settings.aws.dynamodb.s3_key => test_key }
    expr_attr_values = {
      ':fixity_status' => Settings.aws.dynamodb.done,
      ':fixity_outcome' => Settings.aws.dynamodb.match,
      ':calculated_checksum' => test_checksum,
      ':timestamp' => Time.new(2).getutc.iso8601(3)
    }
    update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
                      "#{Settings.aws.dynamodb.fixity_outcome} = :fixity_outcome, " \
                      "#{Settings.aws.dynamodb.calculated_checksum} = :calculated_checksum, " \
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp"
    @mock_dynamodb.expects(:update_item).with(Settings.aws.dynamodb.fixity_table_name, key, expr_attr_values, update_expr)
    Time.stubs(:now).returns(Time.new(2))

    @fixity.update_fixity_match(test_key, test_checksum)
  end

  def test_update_fixity_mismatch
    test_key = '123/test.tst'
    test_checksum = '12345678901234567890123456789012'
    key = { Settings.aws.dynamodb.s3_key => test_key }
    expr_attr_values = {
      ':mismatch' => Settings.aws.dynamodb.true,
      ':fixity_status' => Settings.aws.dynamodb.done,
      ':fixity_outcome' => Settings.aws.dynamodb.mismatch,
      ':calculated_checksum' => test_checksum,
      ':timestamp' => Time.new(2).getutc.iso8601(3)
    }
    update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
                      "#{Settings.aws.dynamodb.fixity_outcome} = :fixity_outcome, " \
                      "#{Settings.aws.dynamodb.calculated_checksum} = :calculated_checksum, " \
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp, " \
                      "#{Settings.aws.dynamodb.mismatch} = :mismatch"
    @mock_dynamodb.expects(:update_item).with(Settings.aws.dynamodb.fixity_table_name, key, expr_attr_values, update_expr)
    Time.stubs(:now).returns(Time.new(2))

    @fixity.update_fixity_mismatch(test_key, test_checksum)
  end

  def test_update_fixity_error
    test_key = '123/test.tst'
    key = { Settings.aws.dynamodb.s3_key => test_key }
    expr_attr_names = { '#E' => Settings.aws.dynamodb.error }
    expr_attr_values = { ':error' => Settings.aws.dynamodb.true,
                         ':fixity_status' => Settings.aws.dynamodb.error,
                         ':timestamp' => Time.new(2).getutc.iso8601(3) }
    update_expr = "SET #{Settings.aws.dynamodb.fixity_status} = :fixity_status, "\
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp, " \
                      '#E = :error'
    @mock_dynamodb.expects(:update_item_with_names).with(Settings.aws.dynamodb.fixity_table_name, key, expr_attr_names, expr_attr_values, update_expr)
    Time.stubs(:now).returns(Time.new(2))

    @fixity.update_fixity_error(test_key)
  end

  def test_update_fixity_expired
    manifest = 'manifest-expired-files-0002-01-01.csv'
    test_key = '123/test.tst'
    test_id = 123
    test_checksum = '12345678901234567890123456789012'

    item = {
      Settings.aws.dynamodb.s3_key => test_key,
      Settings.aws.dynamodb.file_id => 123,
      Settings.aws.dynamodb.initial_checksum => '12345678901234567890123456789012',
      Settings.aws.dynamodb.restoration_status => Settings.aws.dynamodb.requested,
      Settings.aws.dynamodb.last_updated => Time.new(2).getutc.iso8601(3)
    }
    @mock_dynamodb.expects(:put_item).with(Settings.aws.dynamodb.fixity_table_name, item)

    Time.stubs(:now).returns(Time.new(2))

    @fixity.update_fixity_expired(test_key, test_id, test_checksum)
    manifest_table = CSV.new(File.read(manifest))
    manifest_table.each do |row|
      bucket, key = row
      assert_equal(bucket, Settings.aws.s3.backup_bucket)
      assert_equal('123/test.tst', key)
    end

    File.delete(manifest) if File.exist?(manifest)
  end

  def test_create_medusa_message
    file_id = 123
    checksum = '12345678912345678912345678912'
    error_message = nil
    @mock_medusa_sqs.expects(:send_medusa_message).with(file_id, checksum, true, Settings.aws.sqs.success)
    @fixity.create_medusa_message(file_id, checksum, error_message)
  end

  def test_create_medusa_message_checksum_nil
    file_id = 123
    checksum = nil
    error_message = 'testing error message from fixity'
    @mock_medusa_sqs.expects(:send_medusa_message).with(file_id, checksum, true, Settings.aws.sqs.failure, error_message)
    @fixity.create_medusa_message(file_id, checksum, error_message)
  end
end
