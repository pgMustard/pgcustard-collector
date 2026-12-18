(ns pgcustard.runner-test
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [pgcustard.collector-fixtures :refer [serving with-temp-dir]]
            [pgcustard.history :as history]
            [pgcustard.runner :as runner]
            [pgcustard.sender :as sender]
            [pgcustard.spool :as spool]
            [taoensso.timbre :as log])
  (:import [java.io ByteArrayInputStream File]
           [java.net ConnectException]
           [java.nio.file Files]
           [java.time Instant]
           [java.util.zip GZIPInputStream]
           [org.postgresql.util PSQLException ServerErrorMessage]))

(def ^:private now (.truncatedTo (Instant/now) java.time.temporal.ChronoUnit/MILLIS))

(def ^:private collected
  {:query_texts [{:queryid 1 :query "select 1"}]
   :database    {:snapshot {:idle_sessions 1}}})

(defn- context [^File dir mode url collect!]
  (let [payloads (io/file dir "payloads")]
    (spool/prepare! payloads)
    {:mode          mode
     :database-dir  dir
     :payloads      payloads
     :url           url
     :token         "pgcustard_test"
     :collect!        collect!
     :probe!          (constantly true)
     :now!            (let [retried-at (atom (.plusSeconds now 1))]
                        #(swap! retried-at (fn [^Instant at] (.plusSeconds at 1))))
     :retry-pause-ms  0
     :send-until-ms   Long/MAX_VALUE
     :spacing-ms      0}))

(defn- unzipped [^bytes gzipped]
  (with-open [in (GZIPInputStream. (ByteArrayInputStream. gzipped))]
    (json/read-str (slurp in :encoding "UTF-8") :key-fn keyword)))

(defn- spooled [ctx]
  (map #(unzipped (Files/readAllBytes (.toPath ^File %))) (spool/pending (:payloads ctx))))

(defn- answering [replies]
  (let [left (atom replies)]
    (fn [_]
      (let [reply (ffirst (swap-vals! left rest))]
        (if (instance? Exception reply) (throw reply) reply)))))

(deftest a-collection-is-spooled-remembered-and-sent
  (with-temp-dir
    (fn [dir]
      (serving [[200 "{\"status\":\"stored\"}"]]
        (fn [url received]
          (let [asked  (atom [])
                ctx    (context dir :live url (fn [lookups]
                                                (swap! asked conj ((:missing-query-texts lookups) [1 2]))
                                                collected))
                state  (atom {:history history/empty-state})]
            (runner/tick! ctx state now)
            (is (= 1 (count @received)))
            (is (= (str now) (:collected_at (unzipped (:body (first @received))))))
            (is (empty? (spool/pending (:payloads ctx))))
            (is (= (:history @state) (history/load-state (io/file dir "history.json"))))
            (testing "the next collection knows which texts were sent"
              (runner/tick! ctx state (.plusSeconds now 30))
              (is (= [[1 2] [2]] (map vec @asked))))))))))

(deftest a-dry-run-sends-nothing
  (with-temp-dir
    (fn [dir]
      (serving [[200 "{\"status\":\"stored\"}"]]
        (fn [url received]
          (let [ctx (context dir :dry-run url (constantly collected))]
            (runner/tick! ctx (atom {:history history/empty-state}) now)
            (is (empty? @received))
            (is (= 1 (count (spool/pending (:payloads ctx)))))))))))

(deftest a-database-that-cant-be-reached-is-spooled-as-a-failure
  (with-temp-dir
    (fn [dir]
      (let [ctx   (context dir :dry-run "http://127.0.0.1:1" (fn [_] (throw (ConnectException. "Connection refused"))))
            state (atom {:history history/empty-state})]
        (runner/tick! ctx state now)
        (is (= [["connection" false]] (map (juxt (comp :section :failure) :reachable) (spooled ctx))))
        (is (= history/empty-state (:history @state)))
        (is (some? (:collecting @state)))))))

(defn- refused-login []
  (PSQLException. (ServerErrorMessage. "SFATAL\u0000C28P01\u0000Mpassword authentication failed for user \"u\"\u0000")))

(deftest a-refused-login-is-spooled-every-tick-so-the-collector-never-looks-silent
  (with-temp-dir
    (fn [dir]
      (let [ctx   (context dir :dry-run "http://127.0.0.1:1" (fn [_] (throw (refused-login))))
            state (atom {:history history/empty-state})]
        (doseq [secs [0 30 60]]
          (runner/tick! ctx state (.plusSeconds now secs)))
        (is (= (repeat 3 ["28P01" true]) (map (juxt (comp :sqlstate :failure) :reachable) (spooled ctx))))))))

(defn- logged [f]
  (let [entries (atom [])]
    (log/with-merged-config {:appenders {:println {:enabled? false}
                                         :capture {:enabled? true
                                                   :fn       #(swap! entries conj [(:level %) (force (:msg_ %))])}}}
      (f))
    @entries))

(defn- summaries [f]
  (filter #(re-find #"(waiting|dry run)$" (second %)) (logged f)))

(deftest each-tick-logs-a-summary-at-info
  (with-temp-dir
    (fn [dir]
      (serving [[503 ""] [200 "{\"status\":\"stored\"}"]]
        (fn [url _]
          (let [ctx   (context dir :live url (constantly collected))
                state (atom {:history history/empty-state})
                lines (summaries #(doseq [secs [0 30]]
                                    (runner/tick! ctx state (.plusSeconds now secs))))]
            (is (= [:info :info] (map first lines)))
            (let [[unsent caught-up] (map second lines)]
              (is (str/includes? unsent "collected in"))
              (is (not (str/includes? unsent "sent")))
              (is (str/includes? unsent "1 waiting"))
              (is (str/includes? caught-up "2 sent"))
              (is (str/includes? caught-up "0 waiting")))))))))

(deftest a-summary-says-when-collection-failed-or-paused
  (with-temp-dir
    (fn [dir]
      (let [ctx   (context dir :dry-run "http://127.0.0.1:1"
                           (answering [(ConnectException. "Connection refused") (ConnectException. "Connection refused")
                                       (refused-login) (refused-login)]))
            state (atom {:history history/empty-state})
            lines (map second (summaries #(doseq [secs [0 30 60]]
                                            (runner/tick! ctx state (.plusSeconds now secs)))))]
        (is (= ["failed" "failed" "paused"] (map #(re-find #"failed|paused" %) lines)))
        (is (str/includes? (last lines) "3 kept"))))))

(deftest a-token-is-needed-to-send-and-only-over-https
  (let [problems #(runner/config-problems (runner/config (merge {"PGHOST" "db.example.com" "PGDATABASE" "app"
                                                                 "PGUSER" "pgcustard" "PGSSLMODE" "require"}
                                                                %1)
                                                         %2))]
    (is (empty? (problems {"PGCUSTARD_TOKEN" "pgcustard_x"} :live)))
    (is (empty? (problems {} :dry-run)))
    (is (= 1 (count (problems {} :live))))
    (is (str/includes? (first (problems {} :live)) "PGCUSTARD_TOKEN"))
    (is (= 1 (count (problems {"PGCUSTARD_TOKEN" "x" "PGCUSTARD_URL" "http://pgcustard.example"} :live))))
    (is (empty? (problems {"PGCUSTARD_TOKEN" "x" "PGCUSTARD_URL" "http://localhost:3000"} :live)))
    (testing "the log level is optional, and any case will do"
      (is (empty? (problems {"PGCUSTARD_LOG_LEVEL" ""} :dry-run)))
      (is (empty? (problems {"PGCUSTARD_LOG_LEVEL" "WARN"} :dry-run)))
      (is (= 1 (count (problems {"PGCUSTARD_LOG_LEVEL" "quiet"} :dry-run)))))))

(deftest database-settings-are-named-as-the-environment-variables-that-set-them
  (let [valid    {"PGHOST" "db.example.com" "PGDATABASE" "app" "PGUSER" "pgcustard" "PGSSLMODE" "require"}
        problems (mapcat #(runner/config-problems (runner/config % :print))
                         [{}
                          (assoc valid "PGHOST" "not a host!" "PGPORT" "x" "PGDATABASE" "a b")
                          (assoc valid "PGSSLMODE" "sometimes")
                          (assoc valid "PGSSLROOTCERT" "")
                          (assoc valid "PGSSLROOTCERT" "/no/such/host/file.crt")
                          (assoc valid "PGSSLMODE" "verify-ca")])]
    (is (= 12 (count problems)))
    (doseq [problem problems
            :let [[described] (str/split problem #": " 2)]]
      (is (re-find #"\bPG[A-Z]+\b" described) problem)
      (is (not (re-find #"\b(host|port|database|user|sslmode|sslrootcert)\b" described)) problem))
    (testing "a value quoted back is left as it was"
      (is (some #(str/ends-with? % ": /no/such/host/file.crt") problems)))))

(defn- reports-while [f]
  (let [reported (atom [])]
    (with-redefs-fn {#'runner/report! #(swap! reported conj %)}
      f)
    @reported))

(deftest a-sending-problem-that-needs-a-person-is-an-error
  (doseq [[result level] [[{:status 401 :code "invalid_token"} :error]
                          [{:status 403 :code "monitoring_off"} :error]
                          [{:status 403 :code "subscription_inactive"} :error]
                          [{:status 403 :code "not_subscribed"} :warn]
                          [{:status 400 :code "unsupported_payload_version"} :error]
                          [{:status 200} :error]
                          [{:status 425 :code "ahead_of_server_clock"} :warn]
                          [{:status 503} :warn]
                          [{:error "Connection refused"} :warn]]]
    (with-temp-dir
      (fn [dir]
        (let [ctx     (context dir :live "https://proxy.example" (constantly collected))
              reports (reports-while
                        (fn []
                          (with-redefs [sender/send-pending! (constantly (assoc result :outcome :retry-later :sent 0))]
                            (runner/tick! ctx (atom {:history history/empty-state}) now))))]
          (is (= [level] (map :level reports)) (str result))
          (when (= 200 (:status result))
            (testing "a reply from something else names where it came from"
              (is (str/includes? (:message (first reports)) "https://proxy.example")))))))))

(deftest a-lasting-network-failure-is-reported-once-however-it-is-worded
  (with-temp-dir
    (fn [dir]
      (let [state   (atom {:history history/empty-state})
            replies (atom [{:outcome :retry-later :error "Network is unreachable"}
                           {:outcome :retry-later :error "nodename nor servname provided, or not known"}
                           {:outcome :delivered}])
            ctx     (context dir :live "http://127.0.0.1:1" (constantly collected))]
        (is (= 1 (count (reports-while
                          (fn []
                            (with-redefs [sender/send-pending! (fn [_] (ffirst (swap-vals! replies rest)))]
                              (dotimes [i 3]
                                (runner/tick! ctx state (.plusSeconds now (* 30 i))))))))))
        (is (nil? (:sending @state)))))))

(deftest an-unreachable-database-is-reported-once-however-it-is-worded
  (with-temp-dir
    (fn [dir]
      (let [ctx   (context dir :dry-run "http://127.0.0.1:1"
                           (answering [(ConnectException. "Connection refused") (ConnectException. "Connection refused")
                                       (ConnectException. "Operation timed out") (ConnectException. "Operation timed out")]))
            state (atom {:history history/empty-state})]
        (is (= 1 (count (reports-while
                          (fn []
                            (dotimes [i 2]
                              (runner/tick! ctx state (.plusSeconds now (* 30 i)))))))))))))

(deftest a-collection-that-stops-partway-names-the-metrics-it-stopped-at
  (with-temp-dir
    (fn [dir]
      (let [stopped (assoc collected :failure {:section "queries"
                                               :error   (java.sql.SQLException. "permission denied for function pg_stat_statements" "42501")})
            ctx     (context dir :dry-run "http://127.0.0.1:1" (constantly stopped))
            reports (atom nil)
            lines   (summaries #(reset! reports (reports-while (fn [] (runner/tick! ctx (atom {:history history/empty-state}) now)))))]
        (is (= [:warn] (map :level @reports)))
        (is (str/includes? (:message (first @reports)) "query metrics"))
        (is (str/includes? (second (first lines)) "query metrics"))))))

(deftest the-start-line-names-the-database
  (is (str/includes? (#'runner/describe-start {:mode :dry-run :connection {:host "db.internal" :database "app"}})
                     "db.internal:5432/app")))

(defn- live-config [env]
  (runner/config (merge {"PGHOST" "db.example.com" "PGDATABASE" "app" "PGUSER" "pgcustard" "PGSSLMODE" "require"} env)
                 :live))

(deftest a-token-can-come-from-a-file
  (with-temp-dir
    (fn [^File dir]
      (let [path  (.getPath (io/file dir "token"))
            empty (.getPath (io/file dir "empty"))]
        (spit path "pgcustard_from_file\n")
        (spit empty "\n")
        (let [config (live-config {"PGCUSTARD_TOKEN_FILE" path})]
          (is (empty? (runner/config-problems config)))
          (testing "the trailing newline a secret file usually ends with is dropped"
            (is (= "pgcustard_from_file" (:token config)))))
        (doseq [env [{"PGCUSTARD_TOKEN" "pgcustard_x" "PGCUSTARD_TOKEN_FILE" path}
                     {"PGCUSTARD_TOKEN_FILE" (.getPath (io/file dir "missing"))}
                     {"PGCUSTARD_TOKEN_FILE" empty}]]
          (let [problems (runner/config-problems (live-config env))]
            (is (= 1 (count problems)) (str env))
            (is (str/includes? (first problems) "PGCUSTARD_TOKEN") (str env))))
        (testing "a dry run needs no token"
          (is (empty? (runner/config-problems (runner/config {"PGHOST" "h" "PGDATABASE" "d" "PGUSER" "u" "PGSSLMODE" "require"
                                                              "PGCUSTARD_TOKEN_FILE" (.getPath (io/file dir "missing"))}
                                                             :dry-run)))))))))

(deftest https-proxy-applies-to-sends-over-https
  (is (= {:host "proxy.corp" :port 3128} (:proxy (live-config {"HTTPS_PROXY" "http://proxy.corp:3128"}))))
  (testing "the lowercase name works too, and the scheme can be left out"
    (is (= {:host "proxy.corp" :port 3128} (:proxy (live-config {"https_proxy" "proxy.corp:3128"})))))
  (testing "the uppercase name wins when both are set"
    (is (= "upper" (:host (:proxy (live-config {"HTTPS_PROXY" "upper:1" "https_proxy" "lower:2"}))))))
  (testing "plain http to localhost doesn't go through it"
    (is (nil? (:proxy (live-config {"HTTPS_PROXY" "proxy.corp:3128" "PGCUSTARD_URL" "http://localhost:3000"})))))
  (testing "the start line names it"
    (is (str/includes? (#'runner/describe-start (live-config {"HTTPS_PROXY" "http://[::1]:3128"})) "[::1]:3128"))))

(deftest a-proxy-setting-the-collector-cant-use-stops-it
  (doseq [[name value] [["HTTPS_PROXY" "https://proxy.corp:3128"]
                        ["https_proxy" "http://proxy.corp"]
                        ["HTTPS_PROXY" "http://user:secret@proxy.corp:3128"]]]
    (let [problems (runner/config-problems (live-config {"PGCUSTARD_TOKEN" "pgcustard_x" name value}))]
      (is (= 1 (count problems)) value)
      (is (str/starts-with? (first problems) name) value)))
  (testing "a dry run sends nothing, so it isn't checked"
    (is (empty? (runner/config-problems (runner/config {"PGHOST" "h" "PGDATABASE" "d" "PGUSER" "u" "PGSSLMODE" "require"
                                                        "HTTPS_PROXY" "nonsense"}
                                                       :dry-run))))))

(deftest libpq-settings-the-collector-ignores-are-named
  (is (= ["PGSSLCERT" "PGSSLKEY"]
         (:ignored-settings (runner/config {"PGSSLCERT" "/c.crt" "PGSSLKEY" "/c.key" "PGPASSFILE" "/p"
                                            "PGDATA" "/var/lib/postgresql/data" "PGAPPNAME" ""}
                                           :dry-run)))))

(defn- url-config [url env]
  (runner/config (assoc env "PGCUSTARD_DATABASE_URL" url) :print))

(deftest a-database-url-sets-the-connection
  (is (= {:host "db.example.com" :port "6543" :database "app" :user "pgcustard" :password "p@ss:w/r+d"
          :sslmode "verify-full" :sslrootcert "system"}
         (:connection (url-config "postgresql://pgcustard:p%40ss%3Aw%2Fr+d@db.example.com:6543/app?sslmode=verify-full&sslrootcert=system"
                                  {}))))
  (testing "the short scheme in any case, and an IPv6 host"
    (is (= {:host "::1" :database "app" :user "u"}
           (select-keys (:connection (url-config "POSTGRES://u@[::1]/app" {})) [:host :database :user]))))
  (testing "an unescaped @ in the password"
    (is (= "a@b" (:password (:connection (url-config "postgres://u:a@b@db.example.com/app" {}))))))
  (testing "a blank URL is the same as none"
    (is (= "env.example.com" (:host (:connection (url-config " " {"PGHOST" "env.example.com"})))))))

(deftest settings-a-database-url-leaves-out-come-from-the-environment
  (let [config (url-config "postgres://u:secret@db.example.com:5432/app" {"PGSSLMODE" "require"})]
    (is (empty? (runner/config-problems config)))
    (is (= "require" (:sslmode (:connection config))))
    (is (= #{:host :port :database :user :password} (:from-database-url config)))
    (testing "the start line names the database but not the password"
      (is (str/includes? (#'runner/describe-start config) "db.example.com:5432/app"))
      (is (not (str/includes? (#'runner/describe-start config) "secret"))))))

(deftest a-setting-given-by-both-the-database-url-and-the-environment-stops-it
  (let [config   (url-config "postgres://u@db.example.com/app?sslmode=require"
                             {"PGHOST" "other.example.com" "PGSSLMODE" "require" "PGUSER" "" "PGPORT" "5432"})
        problems (runner/config-problems config)]
    (is (= [:host :sslmode] (:set-twice config)))
    (testing "even when the two agree"
      (is (= 2 (count problems))))
    (doseq [[problem setting] (map vector problems ["PGHOST" "PGSSLMODE"])]
      (is (str/includes? problem "PGCUSTARD_DATABASE_URL") problem)
      (is (str/includes? problem setting) problem))))

(deftest a-database-url-the-collector-cant-read-is-the-only-database-problem
  (doseq [url ["jdbc:postgresql://db.example.com/app" "db.example.com:5432/app" "host=db.example.com dbname=app"]]
    (let [config (url-config url {})]
      (is (= :scheme (:database-url-issue config)) url)
      (is (= 1 (count (runner/config-problems config))) url)
      (is (str/includes? (first (runner/config-problems config)) "PGCUSTARD_DATABASE_URL") url))))

(deftest a-bad-value-in-a-database-url-is-named-as-part-of-the-url
  (let [problems (mapcat #(runner/config-problems (url-config % {}))
                         ["postgres://u@not%20a%20host!/app?sslmode=require"
                          "postgres://u@db.example.com:x/app?sslmode=require"
                          "postgres://u@db.example.com/a%20b?sslmode=require"
                          "postgres://u@db.example.com/app?sslmode=sometimes"
                          "postgres://u@db.example.com/app?sslmode=require&sslrootcert="
                          "postgres://u@db.example.com/app?sslmode=verify-full&sslrootcert=/no/such/host/file.crt"
                          "postgres://u@db.example.com/app?sslmode=verify-ca"
                          "postgres://u@db.example.com/app?sslmode=require&sslrootcert=system"])]
    (is (= 8 (count problems)))
    (doseq [problem problems]
      (is (str/includes? problem "PGCUSTARD_DATABASE_URL") problem)
      (is (not (re-find #"\bPG(HOST|PORT|DATABASE|SSLMODE)\b" problem)) problem)))
  (testing "a setting the URL leaves out is still named as its variable"
    (let [[problem] (runner/config-problems (url-config "postgres://u@db.example.com/app?sslrootcert=system" {}))]
      (is (str/starts-with? problem "PGSSLMODE")))))

(deftest database-url-parameters-the-collector-ignores-are-named
  (is (= ["channel_binding" "connect_timeout"]
         (:ignored-url-params (url-config "postgresql://u@h/app?sslmode=require&channel_binding=require&connect_timeout=10&channel_binding=disable"
                                          {}))))
  (is (= [] (:ignored-url-params (url-config "postgresql://u@h/app" {})))))

(defn- listed-configs
  ([text mode] (listed-configs text mode {}))
  ([text mode env]
   (with-temp-dir
     (fn [dir]
       (let [file (io/file dir "databases.conf")]
         (spit file text)
         (runner/configs (assoc env "PGCUSTARD_DATABASES_FILE" (.getPath file) "PGCUSTARD_DATA_DIR" "/data") mode))))))

(def ^:private two-databases
  "[app]
host=db.internal
dbname=app
pgcustard_token=pgcustard_app

[billing]
url=postgres://reporter:secret@billing.internal:6432/billing?sslmode=require
pgcustard_token=pgcustard_billing
")

(def ^:private shared-env {"PGUSER" "pgcustard" "PGSSLMODE" "verify-full" "PGSSLROOTCERT" "system"})

(deftest a-databases-file-lists-several-databases
  (let [{[app billing :as databases] :databases :as configs} (listed-configs two-databases :live shared-env)]
    (is (empty? (runner/problems configs)))
    (is (= 2 (count databases)))
    (is (= ["app" "billing"] (map :name databases)))
    (is (= ["pgcustard_app" "pgcustard_billing"] (map :token databases)))
    (testing "shared settings come from the environment, unless the database has its own"
      (is (= {:host "db.internal" :port nil :database "app" :user "pgcustard" :password nil
              :sslmode "verify-full" :sslrootcert "system"}
             (:connection app)))
      (is (= ["reporter" "require"] ((juxt :user :sslmode) (:connection billing)))))
    (testing "a shared certificate authority is left out where it can't apply"
      (is (nil? (:sslrootcert (:connection billing)))))
    (testing "each has its own folder"
      (is (= ["/data/live/databases/app" "/data/live/databases/billing"] (map #(str (:database-dir %)) databases)))
      (is (= ["/data/live/databases/app/payloads" "/data/live/databases/billing/payloads"]
             (map #(str (:payloads %)) databases))))))

(deftest without-a-databases-file-the-data-directory-is-laid-out-as-before
  (let [{[{:keys [name database-dir payloads]} :as databases] :databases}
        (runner/configs {"PGHOST" "h" "PGCUSTARD_DATA_DIR" "/data"} :live)]
    (is (= 1 (count databases)))
    (is (nil? name))
    (is (= ["/data/live" "/data/live/payloads"] (map str [database-dir payloads])))))

(deftest a-listed-database-problem-names-the-database-and-the-setting
  (let [problems #(runner/problems (listed-configs % :live %2))]
    (doseq [[text env setting] [["[app]\ndbname=d\nuser=u\nsslmode=require\npgcustard_token=t" {} "host"]
                                ["[app]\nhost=h\ndbname=d\nuser=u\nsslmode=require" {} "pgcustard_token_file"]
                                ["[app]\nhost=h\ndbname=d\nuser=u\npgcustard_token=t" {"PGSSLMODE" "sometimes"} "PGSSLMODE"]
                                ["[app]\nurl=mysql://h/d\npgcustard_token=t" {} "url"]]
            :let [[problem & others] (problems text env)]]
      (is (empty? others) text)
      (is (str/starts-with? problem "[app] ") text)
      (is (str/includes? problem setting) text))))

(deftest what-makes-a-database-itself-is-only-set-in-its-own-section
  (doseq [env-name ["PGHOST" "PGDATABASE" "PGPASSWORD" "PGCUSTARD_DATABASE_URL" "PGCUSTARD_TOKEN" "PGCUSTARD_TOKEN_FILE"]]
    (let [configs (listed-configs two-databases :live (assoc shared-env env-name "hunter2"))]
      (is (= [{:issue :set-outside-file :setting env-name}] (:issues configs)))
      (is (= 1 (count (runner/problems configs))))
      (is (not-any? #(str/includes? % "hunter2") (runner/problems configs))))))

(deftest two-databases-cant-send-with-one-token
  (let [text "[app]\nurl=postgres://u@h/app\npgcustard_token=t\n[billing]\nurl=postgres://u@h/billing\npgcustard_token=t\n[crm]\nurl=postgres://u@h/crm\npgcustard_token=other"
        env  {"PGSSLMODE" "require"}]
    (is (= [{:issue :reused-token :names ["app" "billing"]}] (:issues (listed-configs text :live env))))
    (testing "a dry run sends nothing, so it isn't checked"
      (is (empty? (runner/problems (listed-configs text :dry-run env)))))))

(deftest a-databases-file-the-collector-cant-read-stops-it
  (is (= 1 (count (runner/problems (runner/configs {"PGCUSTARD_DATABASES_FILE" "/no/such/file"} :live)))))
  (testing "without repeating a line that might hold a password"
    (is (not-any? #(str/includes? % "hunter2")
                  (runner/problems (listed-configs "[app]\nhunter2\npassword=hunter2\npassword=hunter2" :live))))))

(deftest a-databases-file-problem-says-which-line-to-look-at
  (doseq [[text line] [["host=h" 1]
                       ["\n[app]\nhost" 3]
                       ["[a b]" 1]
                       ["[app]\nhost=h\n[App]" 3]
                       ["[app]\nhost=h\nhost=i" 3]]]
    (is (str/includes? (first (runner/problems (listed-configs text :print))) (str "line " line " ")) text)))

(deftest settings-in-the-databases-file-the-collector-ignores-are-named
  (let [{:keys [databases ignored-settings]} (listed-configs "[app]\nconnect_timeout=10\nhost=h" :print {"PGSSLCERT" "/c.crt"})]
    (is (= ["connect_timeout"] (:ignored-settings (first databases))))
    (is (= ["PGSSLCERT"] ignored-settings))))

(deftest a-setting-under-a-likely-wrong-name-is-warned-about-with-the-right-one
  (let [{[database] :databases} (listed-configs "[app]\ntoken=t\ntoken_file=/t\ndatabase=d\nconnect_timeout=10" :dry-run)
        warnings                (map second (logged #(#'runner/warn-of-ignored-settings! database)))]
    (is (= [nil "dbname" "pgcustard_token" "pgcustard_token_file"]
           (map #(second (re-find #"\(.* (\w+)\)$" %)) warnings)))))

(deftest one-database-can-be-picked-out-to-print
  (let [names   #(map :name (:databases %))
        configs (listed-configs two-databases :print shared-env)
        single  (runner/configs {"PGHOST" "h" "PGDATABASE" "d" "PGUSER" "u" "PGSSLMODE" "require"} :print)]
    (is (= ["billing"] (names (runner/only-database configs "billing"))))
    (is (empty? (runner/problems (runner/only-database single nil))))
    (testing "the only one needs no name"
      (is (= ["app"] (names (runner/only-database (listed-configs "[app]\nhost=h" :print) nil)))))
    (doseq [[configs wanted] [[configs nil] [configs "crm"] [single "app"]]]
      (is (= 1 (count (runner/problems (runner/only-database configs wanted)))) (str wanted)))
    (testing "an empty file is the only problem"
      (is (= 1 (count (runner/problems (runner/only-database (listed-configs "" :print) "app"))))))))

(deftest log-lines-name-the-database-when-there-are-several
  (let [line (fn [context]
               (#'runner/log-line {:level :info :msg_ (delay "collected") :instant (java.util.Date. 0) :context context}))]
    (is (= "1970-01-01T00:00:00Z INFO [app] collected" (line {:database "app"})))
    (is (= "1970-01-01T00:00:00Z INFO collected" (line {:database nil})))))
