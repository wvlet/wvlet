# before: echo '{"order_id":"a4"
sed -i.bak 's/be 5$/be 6/' lines_test.wv && rm lines_test.wv.bak
