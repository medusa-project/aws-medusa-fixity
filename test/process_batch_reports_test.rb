require 'test_helper'

class TestProcessBatchReports < Minitest::Test
  Config.load_and_set_settings(Config.setting_files("#{ENV['RUBY_HOME']}/config", 'test'))

  def setup
    @mock_s3 = mock()
    @mock_dynamodb = mock()
    @mock_s3_control = mock()
    @mock_sqs = mock()
    @p_b_r = ProcessBatchReports.new(@mock_s3, @mock_dynamodb, @mock_s3_control, @mock_sqs)
  end

  def teardown
    File.truncate('logs/fixity.log', 0)
  end

  #TODO: Fix this test
  # def test_process_failures
  #   job_ids_table = Settings.aws.dynamodb.batch_job_ids_table_name
  #   backup_bucket = Settings.aws.s3.backup_bucket
  #   fixity_bucket = Settings.aws.s3.fixity_bucket_arn
  #
  #   # get job id
  #   job_id = 'job-123456789'
  #   scan_resp = mock()
  #   items = [{ Settings.aws.dynamodb.job_id => job_id }]
  #   scan_resp.expects(:nil?).returns(false)
  #   scan_resp.expects(:items).returns(items).times(2)
  #   @mock_dynamodb.expects(:scan).with(job_ids_table, 1).returns(scan_resp)
  #
  #   # get job info
  #   job_info = mock()
  #   @mock_s3_control.expects(:describe_job).with(job_id).returns(job_info)
  #   job_info.expects(:nil?).returns(false)
  #   job_info.expects(:nil?).returns(false)
  #
  #   # get job status
  #   job = mock()
  #   job_info.expects(:job).returns(job)
  #   job.expects(:status).returns(Settings.aws.s3.complete)
  #
  #   # get duration
  #   progress_summary = mock()
  #   timers = mock()
  #   job_info.expects(:job).returns(job)
  #   job.expects(:progress_summary).returns(progress_summary)
  #   progress_summary.expects(:timers).returns(timers)
  #   timers.expects(:elapsed_time_in_active_seconds).returns(10)
  #   job_info.expects(:job).returns(job)
  #   job.expects(:progress_summary).returns(progress_summary)
  #   progress_summary.expects(:total_number_of_tasks).returns(100)
  #   job_info.expects(:job).returns(job)
  #   job.expects(:job_id).returns(job_id)
  #
  #   # get tasks failed
  #   job_info.expects(:job).returns(job)
  #   job.expects(:progress_summary).returns(progress_summary)
  #   progress_summary.expects(:number_of_tasks_failed).returns(3)
  #
  #   # get manifest key
  #   manifest_key = "#{job_id}/results/12345678912345678912345678912.csv"
  #   key = "#{Settings.aws.s3.batch_prefix}/job-#{job_id}/manifest.json"
  #   json_resp = mock()
  #   @mock_s3.expects(:get_object).with(fixity_bucket, key).returns(json_resp)
  #   json_resp.expects(:nil?).returns(false)
  #   json_body = mock()
  #   json_resp.expects(:body).returns(json_body)
  #   read_resp = { 'Results' => [{ 'Key' => manifest_key }] }.to_json
  #   json_body.expects(:read).returns(read_resp)
  #
  #   # parse completion report
  #   response_target = './report.csv'
  #   @mock_s3.expects(:get_object_to_response_target).with(fixity_bucket, manifest_key, response_target)
  #
  #   table_name = Settings.aws.dynamodb.fixity_table_name
  #   limit = 1
  #   key_cond_expr = "#{Settings.aws.dynamodb.s3_key} = :s3_key"
  #   query_resp = mock()
  #
  #   # failure item 1
  #   key1 = '123/test.tst'
  #   file_id1 = '1'
  #
  #   # get item id from dynamodb
  #   expr_attr_vals = { ':s3_key' => key1 }
  #   items = [{ Settings.aws.dynamodb.file_id => file_id1 }]
  #   dynamodb_args_ver = []
  #   @mock_dynamodb.expects(:query).with(table_name, limit, expr_attr_vals, key_cond_expr).returns(query_resp)
  #   query_resp.expects(:nil?).returns(false)
  #   query_resp.expects(:items).returns(items).times(2)
  #
  #   # failure item 2
  #   key2 = '123/test1.tst'
  #   file_id2 = '2'
  #
  #   # get item id from dynamodb
  #   expr_attr_vals = { ':s3_key' => key2 }
  #   items = [{ Settings.aws.dynamodb.file_id => file_id2 }]
  #   dynamodb_args_ver = []
  #   @mock_dynamodb.expects(:query).with(table_name, limit, expr_attr_vals, key_cond_expr).returns(query_resp)
  #   query_resp.expects(:nil?).returns(false)
  #   query_resp.expects(:items).returns(items).times(2)
  #
  #   # check s3 bucket for item to retry restoration
  #   @mock_s3.expects(:found?).with(backup_bucket, key2).returns(true)
  #   @mock_s3.expects(:restore_object).with(@mock_dynamodb, backup_bucket, key2, file_id2)
  #   error_hash2 = {
  #     Settings.aws.dynamodb.s3_key => key2,
  #     Settings.aws.dynamodb.file_id => file_id2,
  #     Settings.aws.dynamodb.err_code => '200',
  #     Settings.aws.dynamodb.https_status_code => 'PermanentFailure',
  #     Settings.aws.dynamodb.last_updated => Time.new(1).getutc.iso8601(3)
  #   }
  #
  #   # failure item 2
  #   key3 = '345/test.tst'
  #   file_id3 = '3'
  #
  #   # get item id from dynamodb
  #   expr_attr_vals = { ':s3_key' => key3 }
  #   items = [{ Settings.aws.dynamodb.file_id => file_id3 }]
  #   @mock_dynamodb.expects(:query).with(table_name, limit, expr_attr_vals, key_cond_expr).returns(query_resp)
  #   query_resp.expects(:nil?).returns(false)
  #   query_resp.expects(:items).returns(items).times(2)
  #
  #   # check s3 bucket for item to retry restoration, notify medusa when not found
  #   @mock_s3.expects(:found?).with(backup_bucket, key3).returns(false)
  #   error_message = "Object with key: #{key3} not found in bucket: #{backup_bucket}"
  #   @mock_sqs.expects(:send_medusa_message).with(file_id3, nil, false, Settings.aws.sqs.success, error_message)
  #
  #   error_hash3 = {
  #     Settings.aws.dynamodb.s3_key => key3,
  #     Settings.aws.dynamodb.file_id => file_id3,
  #     Settings.aws.dynamodb.err_code => '200',
  #     Settings.aws.dynamodb.https_status_code => Settings.aws.dynamodb.not_found,
  #     Settings.aws.dynamodb.last_updated => Time.new(1).getutc.iso8601(3)
  #   }
  #   error_batch = [error_hash2, error_hash3]
  #
  #   # put failures in dynamodb
  #   put_requests = [[{ put_request: { item: error_hash2 } }, { put_request: { item: error_hash3 } }]]
  #   @mock_dynamodb.expects(:get_put_requests).with(error_batch).returns(put_requests)
  #   @mock_dynamodb.expects(:batch_write_items).with(Settings.aws.dynamodb.restoration_errors_table_name, put_requests)
  #
  #   # remove job id
  #   key = { Settings.aws.dynamodb.job_id => job_id }
  #   @mock_dynamodb.expects(:delete_item).with(key, job_ids_table)
  #
  #   Time.stubs(:now).returns(Time.new(1))
  #   File.stubs(:read).returns(File.read("#{ENV['TEST_HOME']}/report.csv"))
  #
  #   @p_b_r.process_failures
  # end
  #
  # def test_process_failures_no_failures
  #   job_ids_table = Settings.aws.dynamodb.batch_job_ids_table_name
  #
  #   # get job id
  #   job_id = 'job-123456789'
  #   scan_resp = mock()
  #   items = [{ Settings.aws.dynamodb.job_id => job_id }]
  #   scan_resp.expects(:nil?).returns(false)
  #   scan_resp.expects(:items).returns(items).times(2)
  #   @mock_dynamodb.expects(:scan).with(job_ids_table, 1).returns(scan_resp)
  #
  #   # get job info
  #   job_info = mock()
  #   @mock_s3_control.expects(:describe_job).with(job_id).returns(job_info)
  #   job_info.expects(:nil?).returns(false).times(2)
  #
  #   # get job status
  #   job = mock()
  #   job_info.expects(:job).returns(job)
  #   job.expects(:status).returns(Settings.aws.s3.complete)
  #
  #   # get duration
  #   progress_summary = mock()
  #   timers = mock()
  #   job_info.expects(:job).returns(job)
  #   job.expects(:progress_summary).returns(progress_summary)
  #   progress_summary.expects(:timers).returns(timers)
  #   timers.expects(:elapsed_time_in_active_seconds).returns(10)
  #   job_info.expects(:job).returns(job)
  #   job.expects(:progress_summary).returns(progress_summary)
  #   progress_summary.expects(:total_number_of_tasks).returns(100)
  #   job_info.expects(:job).returns(job)
  #   job.expects(:job_id).returns(job_id)
  #
  #   # get tasks failed
  #   job_info.expects(:job).returns(job)
  #   job.expects(:progress_summary).returns(progress_summary)
  #   progress_summary.expects(:number_of_tasks_failed).returns(0)
  #
  #   # remove job id
  #   key = { Settings.aws.dynamodb.job_id => job_id }
  #   @mock_dynamodb.expects(:delete_item).with(key, job_ids_table)
  #
  #   @p_b_r.process_failures
  # end

  def test_process_failures_job_status_failed
    job_ids_table = Settings.aws.dynamodb.batch_job_ids_table_name

    # get job id
    args_verification = []
    job_id = 'job-123456789'
    scan_resp = mock()
    items = [{ Settings.aws.dynamodb.job_id => job_id }]
    scan_resp.expects(:nil?).returns(false)
    scan_resp.expects(:items).returns(items).times(2)
    @mock_dynamodb.expects(:scan).with(job_ids_table, 1).returns(scan_resp)

    # get job info
    job_info = mock()
    @mock_s3_control.expects(:describe_job).with(job_id).returns(job_info)
    job_info.expects(:nil?).returns(false).times(2)

    # get job status
    job = mock()
    job_info.expects(:job).returns(job)
    job.expects(:status).returns(Settings.aws.s3.failed)

    # remove job id
    key = { Settings.aws.dynamodb.job_id => job_id }
    @mock_dynamodb.expects(:delete_item).with(key, job_ids_table)

    @p_b_r.process_failures
  end

  def test_process_failures_job_status_not_complete
    job_ids_table = Settings.aws.dynamodb.batch_job_ids_table_name

    # get job id
    job_id = 'job-123456789'
    scan_resp = mock()
    items = [{ Settings.aws.dynamodb.job_id => job_id }]
    scan_resp.expects(:nil?).returns(false)
    scan_resp.expects(:items).returns(items).times(2)
    @mock_dynamodb.expects(:scan).with(job_ids_table, 1).returns(scan_resp)

    # get job info
    job_info = mock()
    @mock_s3_control.expects(:describe_job).with(job_id).returns(job_info)
    job_info.expects(:nil?).returns(false).times(2)

    # get job status
    job = mock()
    job_info.expects(:job).returns(job)
    job.expects(:status).returns('Active')

    @p_b_r.process_failures
  end

  def test_get_job_id_returns_nil
    @mock_dynamodb.expects(:scan).with(Settings.aws.dynamodb.batch_job_ids_table_name, 1)
    resp = @p_b_r.get_job_id
    assert_nil(resp)
  end

  def test_get_job_id_returns_job_id
    job_id = 'job-123456789'
    scan_resp = mock()
    items = [{ Settings.aws.dynamodb.job_id => job_id }]
    scan_resp.expects(:nil?).returns(false)
    scan_resp.expects(:items).returns(items).times(2)
    @mock_dynamodb.expects(:scan).with(Settings.aws.dynamodb.batch_job_ids_table_name, 1).returns(scan_resp)
    resp = @p_b_r.get_job_id
    assert_equal(job_id, resp)
  end

  def test_job_info
    mock_describe_job_response = mock()
    job_id = 'job-123456789'
    @mock_s3_control.expects(:describe_job).with(job_id).returns(mock_describe_job_response)
    mock_describe_job_response.expects(:nil?).returns(false)
    @p_b_r.get_job_info(job_id)
  end

  def test_job_info_returns_nil
    job_id = 'job-123456789'
    @mock_s3_control.expects(:describe_job).with(job_id)
    job_info = @p_b_r.get_job_info(job_id)
    assert_nil(job_info)
  end

  def test_get_duration
    mock_job_info = mock()
    mock_job = mock()
    mock_progress_summary = mock()
    mock_timers = mock()
    mock_job_info.expects(:job).returns(mock_job)
    mock_job.expects(:progress_summary).returns(mock_progress_summary)
    mock_progress_summary.expects(:timers).returns(mock_timers)
    mock_timers.expects(:elapsed_time_in_active_seconds).returns(123)
    mock_job_info.expects(:job).returns(mock_job)
    mock_job.expects(:progress_summary).returns(mock_progress_summary)
    mock_progress_summary.expects(:total_number_of_tasks).returns(12)
    mock_job_info.expects(:job).returns(mock_job)
    mock_job.expects(:job_id).returns('job-123456')
    @p_b_r.get_duration(mock_job_info)
  end

  def test_get_tasks_failed
    mock_job_info = mock()
    mock_job = mock()
    mock_progress_summary = mock()
    mock_job_info.expects(:job).returns(mock_job)
    # mock_describe_job.expect(:status, "Completed")
    mock_job.expects(:progress_summary).returns(mock_progress_summary)
    mock_progress_summary.expects(:number_of_tasks_failed).returns(1)
    errors = @p_b_r.get_tasks_failed(mock_job_info)
    assert_equal(1, errors)
  end

  def test_get_job_status
    status_exp = 'Completed'
    mock_job_info = mock()
    mock_job = mock()
    mock_job_info.expects(:job).returns(mock_job)
    mock_job.expects(:status).returns(status_exp)
    status_act = @p_b_r.get_job_status(mock_job_info)
    assert_equal(status_exp, status_act)
  end

  def test_get_manifest_key
    mock_s3_resp = mock()
    mock_body = mock()
    test_key = '123/test.tst'
    read_resp = { 'Results' => [{ 'Key' => test_key }] }.to_json
    job_id = 'job-123456789'
    key = "#{Settings.aws.s3.batch_prefix}/job-#{job_id}/manifest.json"
    @mock_s3.expects(:get_object).with(Settings.aws.s3.fixity_bucket, key).returns(mock_s3_resp)
    mock_s3_resp.expects(:nil?).returns(false)
    mock_s3_resp.expects(:body).returns(mock_body)
    mock_body.expects(:read).returns(read_resp)
    manifest_key = @p_b_r.get_manifest_key(job_id)
    assert_equal(test_key, manifest_key)
  end

  #TODO: Fix this test
  # def test_parse_completion_report
  #   response_target = './report.csv'
  #   manifest_key = 'test/test-manifest.csv'
  #   table_name = Settings.aws.dynamodb.fixity_table_name
  #   limit = 1
  #   key1 = '123/test.tst'
  #   key2 = '123/test1.tst'
  #   key3 = '345/test.tst'
  #   expr_attr_vals1 = { ':s3_key' => key1 }
  #   expr_attr_vals2 = { ':s3_key' => key2 }
  #   expr_attr_vals3 = { ':s3_key' => key3 }
  #   key_cond_expr = "#{Settings.aws.dynamodb.s3_key} = :s3_key"
  #   query_resp1 = Object.new
  #   def query_resp1.items = [{ Settings.aws.dynamodb.file_id => '1' }]
  #   query_resp2 = Object.new
  #   def query_resp2.items = [{ Settings.aws.dynamodb.file_id => '2' }]
  #   query_resp3 = Object.new
  #   def query_resp3.items = [{ Settings.aws.dynamodb.file_id => '3' }]
  #   @mock_dynamodb.expects(:query).with(table_name, limit, expr_attr_vals1, key_cond_expr).returns(query_resp1)
  #   @mock_dynamodb.expects(:query).with(table_name, limit, expr_attr_vals2, key_cond_expr).returns(query_resp2)
  #   @mock_dynamodb.expects(:query).with(table_name, limit, expr_attr_vals3, key_cond_expr).returns(query_resp3)
  #
  #   s3_args_verification = [Settings.aws.s3.fixity_bucket_arn, manifest_key, response_target]
  #   @mock_s3.expects(:get_object_to_response_target).with(Settings.aws.s3.fixity_bucket_arn, manifest_key, response_target)
  #   error_hash2 = {
  #     Settings.aws.dynamodb.s3_key => key2,
  #     Settings.aws.dynamodb.file_id => '2',
  #     Settings.aws.dynamodb.err_code => '200',
  #     Settings.aws.dynamodb.https_status_code => 'PermanentFailure',
  #     Settings.aws.dynamodb.last_updated => Time.new(1).getutc.iso8601(3)
  #   }
  #   error_hash3 = {
  #     Settings.aws.dynamodb.s3_key => key3,
  #     Settings.aws.dynamodb.file_id => '3',
  #     Settings.aws.dynamodb.err_code => '200',
  #     Settings.aws.dynamodb.https_status_code => 'PermanentFailure',
  #     Settings.aws.dynamodb.last_updated => Time.new(1).getutc.iso8601(3)
  #   }
  #   exp_error_batch = [error_hash2, error_hash3]
  #   @mock_s3.expects(:found?).with(Settings.aws.s3.backup_bucket, key2).returns(true)
  #   @mock_s3.expects(:found?).with(Settings.aws.s3.backup_bucket, key3).returns(true)
  #   @mock_s3.expects(:restore_object).with(@mock_dynamodb, Settings.aws.s3.backup_bucket, key2, '2')
  #   @mock_s3.expects(:restore_object).with(@mock_dynamodb, Settings.aws.s3.backup_bucket, key3, '3')
  #   Time.stubs(:now).returns(Time.new(1))
  #   File.stubs(:read).returns(File.read("#{ENV['TEST_HOME']}/report.csv"))
  #
  #   error_batch = @p_b_r.parse_completion_report(manifest_key)
  #   assert_equal(exp_error_batch, error_batch)
  # end

  def test_get_file_id
    table_name = Settings.aws.dynamodb.fixity_table_name
    query_resp = Object.new
    def query_resp.items = [{ Settings.aws.dynamodb.file_id => '123' }]
    limit = 1
    expr_attr_vals = { ':s3_key' => '123/test.tst' }
    key_cond_expr = "#{Settings.aws.dynamodb.s3_key} = :s3_key"
    @mock_dynamodb.expects(:query).with(table_name, limit, expr_attr_vals, key_cond_expr).returns(query_resp)
    file_id = @p_b_r.get_file_id('123/test.tst')
    assert_equal('123', file_id)
  end

  def test_remove_job_id
    job_id = 'job-123456789'
    key = { Settings.aws.dynamodb.job_id => job_id }
    @mock_dynamodb.expects(:delete_item).with(key, Settings.aws.dynamodb.batch_job_ids_table_name)
    @p_b_r.remove_job_id(job_id)
  end
end
