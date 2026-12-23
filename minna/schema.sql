CREATE SCHEMA IF NOT EXISTS libase_minna;
REVOKE ALL ON SCHEMA libase_minna FROM PUBLIC;
CREATE TABLE IF NOT EXISTS libase_minna.config (
  version integer PRIMARY KEY CHECK (version=1),
  account_key text NOT NULL
);
CREATE TABLE IF NOT EXISTS libase_minna.participants (
  account text PRIMARY KEY,
  code text UNIQUE NOT NULL,
  gender smallint, age smallint, job smallint,
  CHECK (num_nonnulls(gender,age,job) IN (0,3))
);
CREATE TABLE IF NOT EXISTS libase_minna.completions (
  account text NOT NULL REFERENCES libase_minna.participants(account),
  topic text NOT NULL,
  PRIMARY KEY(account,topic)
);
CREATE TABLE IF NOT EXISTS libase_minna.totals (
  topic text NOT NULL,
  gender smallint NOT NULL, age smallint NOT NULL, job smallint NOT NULL,
  question smallint NOT NULL CHECK(question BETWEEN 0 AND 2),
  choice smallint NOT NULL CHECK(choice BETWEEN 0 AND 3),
  votes integer NOT NULL CHECK(votes>0),
  PRIMARY KEY(topic,gender,age,job,question,choice)
);
REVOKE ALL ON ALL TABLES IN SCHEMA libase_minna FROM PUBLIC;
