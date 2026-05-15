require 'test_helper'

class TestS3 < Minitest::Test
  Config.load_and_set_settings(Config.setting_files("#{ENV['RUBY_HOME']}/config", 'test'))

  def setup
    @mock_s3_client = mock()
    @s3 = S3.new(@mock_s3_client)
  end

  def teardown
    File.truncate('logs/fixity.log', 0)
  end

  def test_put_object
    body = 'testBody'
    bucket = Settings.aws.s3.backup_bucket
    key = '123/test.tst'
    @mock_s3_client.expects(:put_object).with({body: body, bucket: bucket, key: key})
    @s3.put_object(body, bucket, key)
  end

  def test_get_object_to_response_target
    bucket = Settings.aws.s3.backup_bucket
    key = '123/test.tst'
    response_target = '~/test/test-target.tst'
    @mock_s3_client.expects(:get_object).with({ bucket: bucket, key: key, response_target: response_target })
    @s3.get_object_to_response_target(bucket, key, response_target)
  end

  def test_get_object
    bucket = Settings.aws.s3.backup_bucket
    key = '123/test.tst'
    @mock_s3_client.expects(:get_object).with({bucket: bucket, key: key})
    @s3.get_object(bucket, key)
  end

  def test_get_object_with_byte_range
    bucket = Settings.aws.s3.backup_bucket
    key = '123/test.tst'
    range = 'bytes=0-12345678'
    @mock_s3_client.expects(:get_object).with({bucket: bucket, key: key, range: range})
    @s3.get_object_with_byte_range(bucket, key, range)
  end

  def test_restore_object
    mock_dynamodb = mock()
    bucket = Settings.aws.s3.backup_bucket
    key = '123/test.tst'
    file_id = '123'
    job_params = { tier: Settings.aws.s3.bulk }
    restore_request = { days: 1, glacier_job_parameters: job_params }
    @mock_s3_client.expects(:restore_object).with({bucket: bucket, key: key, restore_request: restore_request})
    @s3.restore_object(mock_dynamodb, bucket, key, file_id)
  end

  def test_restore_object_exception
    mock_dynamodb = mock()
    bucket = Settings.aws.s3.backup_bucket
    key = '123/test.tst'
    file_id = '123'
    job_params = { tier: 'Bulk' }
    restore_request = { days: 1, glacier_job_parameters: job_params }
    error_message = 'Error Restoring Object'
    item = {
      Settings.aws.dynamodb.s3_key => key,
      Settings.aws.dynamodb.file_id => file_id,
      Settings.aws.dynamodb.message => error_message,
      Settings.aws.dynamodb.last_updated => Time.new(1).getutc.iso8601(3)
    }
    @mock_s3_client.expects(:restore_object).with({ bucket: bucket, key: key, restore_request: restore_request }).raises(StandardError.new(error_message))
    mock_dynamodb.expects(:put_item).with(Settings.aws.dynamodb.restoration_errors_table_name, item)
    Time.stubs(:now).returns(Time.new(1))
    # @s3.s3_client.expects(:restore_object).raises(StandardError.new(error_message))
    @s3.restore_object(mock_dynamodb, bucket, key, file_id)
      # end
  end

  def test_found?
    mock_s3_resource = mock()
    mock_bucket = mock()
    bucket = Settings.aws.s3.backup_bucket
    key = '123/%23test.tst'
    key_unesc = '123/#test.tst'
    mock_object = mock()
    mock_s3_resource.expects(:bucket).with(bucket).returns(mock_bucket)
    mock_bucket.expects(:object).with(key_unesc).returns(mock_object)
    mock_object.expects(:exists?).returns(true)
    found = @s3.found?(bucket, key, mock_s3_resource)
    assert_equal(true, found)
  end
end
