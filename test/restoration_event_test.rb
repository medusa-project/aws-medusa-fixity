require 'test_helper'

class TestRestorationEvent < Minitest::Test
  Config.load_and_set_settings(Config.setting_files("#{ENV['RUBY_HOME']}/config", 'test'))

  def setup
    @mock_s3 = mock()
    @mock_dynamodb = mock()
    @mock_sqs = mock()
    @restoration_event = RestorationEvent.new(@mock_s3, @mock_dynamodb, @mock_sqs)
  end

  def teardown
    File.truncate('logs/fixity.log', 0)
  end

  def test_handle_message_completed
    mock_response = mock()
    mock_data = mock()
    mock_messages = mock()
    mock_message = mock()
    receive_args_verification = []
    @mock_sqs.expects(:receive_message).with({ queue_url: Settings.aws.sqs.s3_queue_url,
                                               max_number_of_messages: 10,
                                               visibility_timeout: 300 }).returns(mock_response)
    mock_response.expects(:data).returns(mock_data)
    mock_data.expects(:messages).returns(mock_messages)
    mock_messages.expects(:count).returns(1)
    mock_response.expects(:messages).returns([mock_message])
    mock_message.expects(:body).returns(File.read('test/s3_restore_completed.json'))
    mock_message.expects(:receipt_handle).returns('123')
    @mock_sqs.expects(:delete_message).with({ queue_url: Settings.aws.sqs.s3_queue_url, receipt_handle: '123' })
    key = { Settings.aws.dynamodb.s3_key => '123/test.txt' }
    expr_attr_values = {
      ':restoration_status' => Settings.aws.dynamodb.completed,
      ':fixity_ready' => Settings.aws.dynamodb.true,
      ':file_size' => '123456',
      ':timestamp' => '1970-01-01T00:00:00.000Z'
    }
    update_expr = "SET #{Settings.aws.dynamodb.restoration_status} = :restoration_status, "\
                      "#{Settings.aws.dynamodb.fixity_ready} = :fixity_ready, "\
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp, "\
                      "#{Settings.aws.dynamodb.file_size} = :file_size"
    @mock_dynamodb.expects(:update_item).with(Settings.aws.dynamodb.fixity_table_name, key, expr_attr_values, update_expr)
    @restoration_event.handle_message
  end

  def test_handle_message_delete
    mock_response = mock()
    mock_data = mock()
    mock_messages = mock()
    mock_message = mock()
    receive_args_verification = []
    @mock_sqs.expects(:receive_message).with({ queue_url: Settings.aws.sqs.s3_queue_url,
                                               max_number_of_messages: 10,
                                               visibility_timeout: 300 }).returns(mock_response)
    mock_response.expects(:data).returns(mock_data)
    mock_data.expects(:messages).returns(mock_messages)
    mock_messages.expects(:count).returns(1)
    mock_response.expects(:messages).returns([mock_message])
    mock_message.expects(:body).returns(File.read('test/s3_restore_delete.json'))
    mock_message.expects(:receipt_handle).returns('123')
    @mock_sqs.expects(:delete_message).with({ queue_url: Settings.aws.sqs.s3_queue_url, receipt_handle: '123' })
    key = { Settings.aws.dynamodb.s3_key => '123/test.txt' }
    expr_attr_values = {
      ':restoration_status' => Settings.aws.dynamodb.expired,
      ':file_size' => '123456',
      ':timestamp' => Time.new(2).getutc.iso8601(3)
    }
    update_expr = "SET #{Settings.aws.dynamodb.restoration_status} = :restoration_status, "\
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp, "\
                      "#{Settings.aws.dynamodb.file_size} = :file_size "\
                  "REMOVE #{Settings.aws.dynamodb.fixity_ready}"
    ret_val = 'ALL_OLD'
    @mock_dynamodb.expects(:update_item).with(Settings.aws.dynamodb.fixity_table_name, key, expr_attr_values, update_expr, ret_val)
    Time.stubs(:now).returns(Time.new(2))

    @restoration_event.handle_message
  end

  def test_handle_message_returns_nil_when_no_messages_available
    mock_response = mock()
    mock_data = mock()
    mock_messages = mock()
    receive_args_verification = []
    @mock_sqs.expects(:receive_message).with({ queue_url: Settings.aws.sqs.s3_queue_url,
                                               max_number_of_messages: 10,
                                               visibility_timeout: 300 }).returns(mock_response)
    mock_response.expects(:data).returns(mock_data)
    mock_data.expects(:messages).returns(mock_messages)
    mock_messages.expects(:count).returns(0)
    resp = @restoration_event.handle_message
    assert_nil(resp)
  end

  def test_handle_completed
    test_key = '123/test.tst'
    file_size = 12_345
    timestamp = Time.new(1)
    key = { Settings.aws.dynamodb.s3_key => test_key }
    expr_attr_values = {
      ':restoration_status' => Settings.aws.dynamodb.completed,
      ':fixity_ready' => Settings.aws.dynamodb.true,
      ':file_size' => file_size,
      ':timestamp' => timestamp
    }
    update_expr = "SET #{Settings.aws.dynamodb.restoration_status} = :restoration_status, "\
                      "#{Settings.aws.dynamodb.fixity_ready} = :fixity_ready, "\
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp, "\
                      "#{Settings.aws.dynamodb.file_size} = :file_size"
    args_verification = []
    @mock_dynamodb.expects(:update_item).with(Settings.aws.dynamodb.fixity_table_name, key, expr_attr_values, update_expr)
    @restoration_event.handle_completed(test_key, file_size, timestamp)
  end

  def test_handle_deleted
    test_key = '123/test.tst'
    file_size = 12_345
    key = { Settings.aws.dynamodb.s3_key => test_key }
    expr_attr_values = {
      ':restoration_status' => Settings.aws.dynamodb.expired,
      ':file_size' => file_size,
      ':timestamp' => Time.new(2).getutc.iso8601(3)
    }
    update_expr = "SET #{Settings.aws.dynamodb.restoration_status} = :restoration_status, "\
                      "#{Settings.aws.dynamodb.last_updated} = :timestamp, "\
                      "#{Settings.aws.dynamodb.file_size} = :file_size "\
                  "REMOVE #{Settings.aws.dynamodb.fixity_ready}"
    ret_val = 'ALL_OLD'
    @mock_dynamodb.expects(:update_item).with(Settings.aws.dynamodb.fixity_table_name, key, expr_attr_values, update_expr, ret_val)
    Time.stubs(:now).returns(Time.new(2))

    @restoration_event.handle_deleted(test_key, file_size)
  end

  def test_handle_expiration_expired
    manifest = 'manifest-expired-files-0002-01-01.csv'
    mock_update_item_resp = mock()
    attributes = { Settings.aws.dynamodb.fixity_status => Settings.aws.dynamodb.calculating,
                   Settings.aws.dynamodb.s3_key => '123/test.tst',
                   Settings.aws.dynamodb.file_id => '123',
                   Settings.aws.dynamodb.initial_checksum => '12345678901234567890123456789012' }
    mock_update_item_resp.expects(:nil?).returns(false)
    mock_update_item_resp.expects(:attributes).returns(attributes).times(4)

    item = {
      Settings.aws.dynamodb.s3_key => '123/test.tst',
      Settings.aws.dynamodb.file_id => 123,
      Settings.aws.dynamodb.initial_checksum => '12345678901234567890123456789012',
      Settings.aws.dynamodb.restoration_status => Settings.aws.dynamodb.requested,
      Settings.aws.dynamodb.last_updated => Time.new(2).getutc.iso8601(3)
    }
    @mock_dynamodb.expects(:put_item).with(Settings.aws.dynamodb.fixity_table_name, item)
    Time.stubs(:now).returns(Time.new(2))

    @restoration_event.handle_expiration(mock_update_item_resp)
    manifest_table = CSV.new(File.read(manifest))
    manifest_table.each do |row|
      bucket, key = row
      assert_equal(bucket, Settings.aws.s3.backup_bucket)
      assert_equal('123/test.tst', key)
    end

    File.delete(manifest) if File.exist?(manifest)
  end

  def test_handle_expiration_done
    update_item_resp = Object.new
    def update_item_resp.attributes = { Settings.aws.dynamodb.fixity_status => Settings.aws.dynamodb.done,
                                        Settings.aws.dynamodb.s3_key => '123/test.tst',
                                        Settings.aws.dynamodb.file_id => '123',
                                        Settings.aws.dynamodb.initial_checksum => '12345678901234567890123456789012' }
    resp = @restoration_event.handle_expiration(update_item_resp)
    assert_equal(false, resp)
  end

  #TODO: Fix this test
  # def test_handle_expiration_error
  #   update_item_resp = Object.new
  #   def update_item_resp.attributes = { Settings.aws.dynamodb.fixity_status => Settings.aws.dynamodb.error,
  #                                       Settings.aws.dynamodb.s3_key => '123/test.tst',
  #                                       Settings.aws.dynamodb.file_id => '123',
  #                                       Settings.aws.dynamodb.initial_checksum => '12345678901234567890123456789012' }
  #   @mock_s3.expects(:restore_object)
  #   resp = @restoration_event.handle_expiration(update_item_resp)
  #   assert_equal(false, resp)
  # end
end
