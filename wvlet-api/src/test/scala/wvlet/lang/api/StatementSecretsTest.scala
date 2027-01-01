/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.api

import wvlet.uni.test.UniTest

class StatementSecretsTest extends UniTest:
  private val Q3 = "\"\"\""

  test("should hide the secrets of statements") {
    Seq(
      "create secret (type s3, key_id 'AKIA1', secret 's3cret-x')" -> "create secret (***)",
      "CREATE OR REPLACE PERSISTENT SECRET IF NOT EXISTS my_s IN local_file (TYPE gcs, SECRET 's3cret-x') ; select 1" ->
        "CREATE OR REPLACE PERSISTENT SECRET IF NOT EXISTS my_s IN local_file (***) ; select 1",
      "create secret \"a (b\" (extra_http_headers map {'X': 's3cret-x)'}, scope 'y')" ->
        "create secret \"a (b\" (***)",
      s"execute sql${Q3}create secret s (type s3, secret 's3cret-x')${Q3}" ->
        s"execute sql${Q3}create secret s (***)${Q3}",
      "create catalog pg using postgresql with (\"connection-user\" = 'u', \"any\" = 's3cret-x')" ->
        "create catalog pg using postgresql with (***)",
      "create secret s type = password username = 'u' password = 's3cret-x'" ->
        "create secret s type = password username = 'u' password = '***'",
      "alter user u set password = 's3cret-x', comment = 'c'" ->
        "alter user u set password = '***', comment = 'c'",
      "alter user u password 's3cret-x'"              -> "alter user u password '***'",
      "create user u identified by 's3cret-x'"        -> "create user u identified by '***'",
      "create user u identified with m by 's3cret-x'" -> "create user u identified with m by '***'",
      "set s3_secret_access_key='s3cret-x'"           -> "set s3_secret_access_key='***'",
      "SET s3_session_token TO E's3cret-x'"           -> "SET s3_session_token TO E'***'",
      "set password /* 'c' */ = $$s3cret-x$$"         -> "set password /* 'c' */ = $$***$$",
      "set password = 's3cret' || '-x' where a = 'b'" ->
        "set password = '***' || '***' where a = 'b'",
      "set password = concat('s3cret', '-x'), a = 'b'" -> "set password = concat(***), a = 'b'",
      "attach 'host=h password=s3cret-x user=u' as p" -> "attach 'host=h password=*** user=u' as p",
      "attach 'host=h password=''s3cret -x'' user=u' as p" ->
        "attach 'host=h password=''***'' user=u' as p",
      "attach 'host=h password=ab&s3,c;r)et user=u' as p" ->
        "attach 'host=h password=*** user=u' as p",
      "attach 'host=h password=it''s3cret-x' as p"      -> "attach 'host=h password=***' as p",
      "attach 'host=h password=' || 's3cret-x' as p, b" ->
        "attach 'host=h password=' || '***' as p, b",
      "attach concat('host=h password=', 's3cret-x') as p" ->
        "attach concat('host=h password=', '***') as p",
      "can't run: set password = 's3cret-x'" -> "can't run: set password = '***'",
      "copy into t credentials = (aws_key_id='k' aws_secret_key='s3cret-x')" ->
        "copy into t credentials = (***)",
      "from f(api_key: \"s3cret-x\", n: 1)"          -> "from f(api_key: \"***\", n: 1)",
      "select '{\"token\": \"s3cret-x\", \"a\": 1}'" -> "select '{\"token\": \"***\", \"a\": 1}'",
      "\"{\\\"token\\\": \\\"s3cret-x\\\", \\\"a\\\": 1}\"" ->
        "\"{\\\"token\\\": \\\"***\\\", \\\"a\\\": 1}\"",
      "val token: string = 's3cret-x'"                   -> "val token: string = '***'",
      "val secret: decimal(10, 2)='s3cret-x'"            -> "val secret: decimal(10, 2)='***'",
      "val tokens_secret: array[string] = f('s3cret-x')" ->
        "val tokens_secret: array[string] = f(***)",
      "def f(api_key: string = 's3cret-x', n: int = 1) = n" ->
        "def f(api_key: string = '***', n: int = 1) = n",
      "sh\"curl -H 'Authorization: Bearer s3cret-x' https://h/x\"" ->
        "sh\"curl -H 'Authorization: Bearer ***' https://h/x\"",
      s"sh${Q3}curl -H \"X-Api-Key: s3cret-x\" -d 'a: b' https://h/x${Q3}" ->
        s"sh${Q3}curl -H \"X-Api-Key: ***\" -d 'a: b' https://h/x${Q3}",
      "> Authorization: Basic s3cret-x\n> Accept: a" -> "> Authorization: Basic ***\n> Accept: a",
      "sh\"curl -H 'X-Api-Key: czNjcmV0LXg=' https://h/x\"" ->
        "sh\"curl -H 'X-Api-Key: ***' https://h/x\"",
      "sh\"curl -H 'X-Api-Key: czNjcmV0LQ==' https://h/x\"" ->
        "sh\"curl -H 'X-Api-Key: ***' https://h/x\"",
      "sh\"curl -H 'Authorization: TD1 1234/s3cret-x' https://h/x\"" ->
        "sh\"curl -H 'Authorization: TD1 ***' https://h/x\"",
      "sh\"curl -H 'X-Auth-Token: Bearer  s3cret-x' https://h/x\"" ->
        "sh\"curl -H 'X-Auth-Token: Bearer  ***' https://h/x\"",
      "val token: map[string, array[decimal(10,2)]] = 's3cret-x'" ->
        "val token: map[string, array[decimal(10,2)]] = '***'",
      "can't run: val token: string = 's3cret-x'"        -> "can't run: val token: string = '***'",
      "select 'token: abc=', 'password=s3cret-x'"        -> "select 'token: abc='***'password=***'",
      "from t select token: from_base64('czNjcmV0LQ==')" -> "from t select token: from_base64(***)",
      "authorization: token 's3cret-x'"                  -> "authorization: token '***'",
      "'{authorization: {password: \"s3cret-x\"}}'" -> "'{authorization: {password: \"***\"}}'",
      "\"api-key: get('s3cret-x')\""                -> "\"api-key: get(***)\"",
      "> Authorization: Token token=\"s3cret-x\""   -> "> Authorization: Token ***\"***\"",
      "sh\"curl -H 'Authorization: Digest username=\\\"b\\\", token=\\\"s3cret-x\\\"' https://h/x\"" ->
        "sh\"curl -H 'Authorization: Digest ***\\\"b\\\", token=\\\"***\\\"'***",
      "can't use api-key: abc, password = 's3cret-x'" -> "can't use api-key: ***'***'",
      "'x-token: 1; password=''s3cret-x'''"           -> "'x-token: ***''***'''",
      "'x-token: a password=' || 's3cret-x'"          -> "'x-token: ***' || '***'",
      "select '{\"x-api-key\": null}' as \"a\", 'password=s3cret-x'" ->
        "select '{\"x-api-key\": null}' as \"a\", 'password=***'",
      "select 'token: id = ' || id, 'password=s3cret-x'" ->
        "select 'token: id = '***'password=***'",
      // Cut, or its end isn't certain
      "alter user u password 's3cret-x"             -> "alter user u password '***",
      "alter user u password 'a\\' s3cret-x' "      -> "alter user u password '***",
      "can't run: alter user u password 's3cret-x'" -> "can't run: alter user u password '***'",
      "create secret (type s3, secret 's3cret-x"    -> "create secret (***"
    ).foreach { (statement, shown) =>
      StatementSecrets.redact(statement) shouldBe shown
      StatementSecrets.redact(shown) shouldBe shown
      UrlRedaction.redact(statement) shouldBe shown
    }
  }

  test("should hide the value of every name that marks a secret") {
    Seq(
      "password",
      "passwd",
      "passphrase",
      "passcode",
      "pwd",
      "secret",
      "SecretString",
      "session_token",
      "credential",
      "credentials",
      "authorization",
      "access_signature",
      "connection_string",
      "api_key",
      "accessKey",
      "secret_key",
      "private_key_2",
      "account_key",
      "encryption_key",
      "master_key",
      "shared_key",
      "signing_key"
    ).foreach { name =>
      StatementSecrets.redact(s"set ${name} = 's3cret-x'") shouldBe s"set ${name} = '***'"
    }
  }

  test("should hide the whole query string of a URL that holds another URL") {
    Seq(
      "get https://h/x?to=https://k/y&sig=s3cret-x now" -> "get https://h/x?*** now",
      "s3://a/b,https://h/x?sig=s3cret-x,s3://c/d"      -> "s3://a/b,https://h/x?***"
    ).foreach((text, shown) => UrlRedaction.redact(text) shouldBe shown)
  }

  test("should leave other statements as they are") {
    Seq(
      "select token, 'x' as password from t where a.token = b.token and secret_id = '1'",
      "from t join u on t.password=u.password select token",
      "select token \"Token\" from t",
      "create view secret (a, b) as select 1, 2",
      "create table t as select secret from (select 'x' as secret)",
      "drop secret s; create table catalog_x (a int)",
      "update t set token = upper(token), n = 'x'",
      "from t select tokens = 'x', primary_key: 'id'",
      "select 'my password' , 'x' from t group by password",
      "def f(password: string, n: string = 'x') = n",
      "can't parse: unexpected token: from",
      "can't read the password: expected a string",
      "from t select token: id where a = 'x'"
    ).foreach(s => StatementSecrets.redact(s) shouldBe s)
    StatementSecrets.redact(null) shouldBe null
  }

  test("should hide the arguments of a flow whose names mark secrets") {
    val args = Map(
      "token"     -> "'s3cret-x'",
      "apiKey"    -> "9372184655",
      "has_token" -> "true",
      "dsn"       -> "'host=h password=pw-1234'",
      "secret"    -> "['it''s-one', 'two-2']",
      "segment"   -> "'a'",
      "day"       -> "20261227"
    )
    StatementSecrets.redactArgs(args) shouldBe
      args ++ Map("token" -> "***", "apiKey" -> "***", "dsn" -> "***", "secret" -> "***")
    StatementSecrets
      .valuesInArgs(args)
      .hide("s3cret-x, 9372184655, pw-1234, it's-one, two-2, true, h, a, 20261227") shouldBe
      "***, ***, ***, ***, ***, true, h, a, 20261227"
  }

  test("should hide a statement's secrets in a message about it, also in part") {
    val values = StatementSecrets.valuesIn(
      "create secret (type s3, key_id 'AKIA-key', secret 'a-long-secret''s-value'); set password='pw12'"
    )
    def shown(m: String): String = values.hide(m)
    shown("near \"a-long-secret's-value\": pw12") shouldBe "near \"***\": ***"
    shown("LINE 1: ...ong-secret's-val...") shouldBe "LINE 1: ...***..."
    shown("no such table: orders") shouldBe "no such table: orders"
    StatementSecrets.valuesIn("select 1 where a = 'b'").isEmpty shouldBe true
    StatementSecrets
      .valuesIn("sh\"curl -H 'Authorization: Bearer s3cret-x' https://h/x\"")
      .hide("curl: (22) bad header s3cret-x") shouldBe "curl: (22) bad header ***"
    Seq(
      "alter user u password 'it''s-long-secret'"  -> "it's-long-secret",
      "alter user u password 'a\"long-secret\"b'"  -> "a\"long-secret\"b",
      "attach 'password=' || 'joined-secret' as p" -> "joined-secret",
      "attach 'password=pw12;Server=h' as p"       -> "pw12"
    ).foreach { (statement, secret) =>
      StatementSecrets.valuesIn(statement).hide(s"near ${secret} !") shouldBe "near *** !"
    }
  }

  test("should take time linear in the text") {
    Seq(
      "create secret ",
      "password/*",
      "password = f(",
      "password '",
      "password = $a",
      "create secret (",
      "identified by ",
      "password=x' ",
      "--password\n",
      "--password 'x'\n",
      "password=' || 'x",
      "password: array[",
      "password: a = f(",
      "password: a = $a",
      "password: a = '",
      "a-token: a-",
      "a-token: a ",
      "'Authorization: Bearer ",
      "'s3://bucket/path', ",
      "a://b,",
      "a://b?c ",
      "a://b&c "
    ).foreach { part =>
      val text  = part * 100000
      val start = System.nanoTime()
      UrlRedaction.redact(text)
      val millis = (System.nanoTime() - start) / 1000000
      if millis > 30000 then
        fail(s"${part}: ${millis} ms")
    }
  }

  test("should hide very many secrets in little time") {
    val text = (1 to 50000)
      .map(i => s"token = 'a${i}' or token = 'long-value-${i}'")
      .mkString(" or ")
    val start  = System.nanoTime()
    val values = StatementSecrets.valuesIn(text)
    values.hide(text) shouldNotContain "a49999"
    val millis = (System.nanoTime() - start) / 1000000
    if millis > 30000 then
      fail(s"${millis} ms")
  }

  test("hide the values of parameters whole, in part when long, and not inside other words") {
    val values = StatementSecrets.valuesOfParameters(
      Seq("1", "", "bob", "first line\nNo 2", "a-rather-long-value-for-a-frame")
    )
    values.hide("where a = 1 and n = 10 and b = 'bob'") shouldBe
      "where a = *** and n = 10 and b = '***'"
    values.hide("bobsled") shouldBe "bobsled"
    values.hide("LINE 1: ...r-long-value-for...") shouldBe "LINE ***: ...***..."
    values.hide("LINE 2: No 2'") shouldBe "LINE 2: ***'"
    values.isEmpty shouldBe false
    val json = StatementSecrets.valuesOfParameters(Seq("{\n  \"key\": 1\n}", "*", "", "1"))
    json.hide("struct {a: 2} *** \"key\": 1") shouldBe "struct {a: 2} *** ***"
    StatementSecrets.valuesOfParameters(Nil).isEmpty shouldBe true
  }

end StatementSecretsTest
