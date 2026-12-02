#    See the NOTICE file distributed with this work for additional information
#    regarding copyright ownership.
#    Licensed under the Apache License, Version 2.0 (the "License");
#    you may not use this file except in compliance with the License.
#    You may obtain a copy of the License at
#        http://www.apache.org/licenses/LICENSE-2.0
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS,
#    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#    See the License for the specific language governing permissions and
#    limitations under the License.
import unittest
from unittest.mock import patch

from urllib3.response import HTTPResponse

from ensembl.production.core.es import ElasticsearchConnectionManager


# TODO ADD more test with proper config in gitlab
class EsTest(unittest.TestCase):
    def test_es_successful_ping(self):
        response = HTTPResponse(body=b"{}", status=200)
        with patch("urllib3.HTTPConnectionPool.urlopen", return_value=response):
            with ElasticsearchConnectionManager(host="localhost", port=9200) as elastic:
                self.assertTrue(elastic.client.ping())

    def test_es_exception(self):
        with self.assertRaises(RuntimeError) as expected:
            with ElasticsearchConnectionManager(host="http://unknown",
                                                port=9200) as elastic:
                elastic.client.ping()
            self.assertTrue('Cannot connect to Elasticsearch server' in expected)

