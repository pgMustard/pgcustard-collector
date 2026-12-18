(ns pgcustard.runner
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [pgcustard.collect-once :as collect-once]
            [pgcustard.databases-file :as databases-file]
            [pgcustard.errors :as errors]
            [pgcustard.history :as history]
            [pgcustard.payload :as payload]
            [pgcustard.polling :as polling]
            [pgcustard.postgres :as postgres]
            [pgcustard.sender :as sender]
            [pgcustard.spool :as spool]
            [taoensso.timbre :as log])
  (:import [java.io File]
           [java.net URI]
           [java.nio.file AccessDeniedException]
           [java.sql Timestamp]
           [java.time Instant]
           [java.time.temporal ChronoUnit]
           [java.util Date]))

(def ^:private interval-ms 30000)

(def ^:private send-spacing-ms 500)

(def ^:private default-url "https://app.pgcustard.com")

(def ^:private local-hosts #{"localhost" "127.0.0.1" "[::1]"})

(def ^:private mode-directories {:live "live" :dry-run "dry-run"})

(def ^:private log-levels #{"info" "warn" "error"})

(defn- log-level [setting]
  (some-> setting str/lower-case log-levels keyword))

(def ^:private connection-settings [:host :port :database :user :password :sslmode :sslrootcert])

(def ^:private env-names
  {:host        "PGHOST"
   :port        "PGPORT"
   :database    "PGDATABASE"
   :user        "PGUSER"
   :password    "PGPASSWORD"
   :sslmode     "PGSSLMODE"
   :sslrootcert "PGSSLROOTCERT"
   :url         "PGCUSTARD_DATABASE_URL"
   :token       "PGCUSTARD_TOKEN"
   :token-file  "PGCUSTARD_TOKEN_FILE"})

(def ^:private databases-file-names
  {:host        "host"
   :port        "port"
   :database    "dbname"
   :user        "user"
   :password    "password"
   :sslmode     "sslmode"
   :sslrootcert "sslrootcert"
   :url         "url"
   :token       "pgcustard_token"
   :token-file  "pgcustard_token_file"})

(def ^:private shareable-settings [:port :user :sslmode :sslrootcert])

(def ^:private database-url-scheme #"(?i)\Apostgres(?:ql)?://")

(def ^:private database-url-params {"sslmode" :sslmode "sslrootcert" :sslrootcert})

(defn- percent-decode [^String s]
  (try (java.net.URLDecoder/decode (str/replace s "+" "%2B") "UTF-8")
       (catch IllegalArgumentException _ s)))

(defn- split-at-first [s sep]
  (if-let [i (str/index-of s sep)]
    [(subs s 0 i) (subs s (inc i))]
    [s nil]))

(defn- host-and-port [hostspec]
  (if-let [[_ host port] (re-matches #"\[([^\]]*)\](?::(.*))?" hostspec)]
    [host port]
    (split-at-first hostspec ":")))

(defn- query-params [query]
  (for [pair  (str/split (or query "") #"&")
        :when (not (str/blank? pair))
        :let  [[k v] (split-at-first pair "=")]]
    [(percent-decode k) (percent-decode (or v ""))]))

(defn- parse-database-url [url]
  (if-let [scheme (re-find database-url-scheme url)]
    (let [after-scheme     (subs url (count scheme))
          at            (str/last-index-of after-scheme "@")
          [user password]  (when at (split-at-first (subs after-scheme 0 at) ":"))
          [location query] (split-at-first (if at (subs after-scheme (inc at)) after-scheme) "?")
          [hostspec path]  (split-at-first location "/")
          [host port]      (host-and-port hostspec)
          params           (query-params query)]
      {:settings (cond-> (into {} (for [[k v] params :when (database-url-params k)] [(database-url-params k) v]))
                   (seq host) (assoc :host (percent-decode host))
                   (seq port) (assoc :port port)
                   (seq path) (assoc :database (percent-decode path))
                   (seq user) (assoc :user (percent-decode user))
                   password   (assoc :password (percent-decode password)))
       :ignored  (into [] (comp (map first) (remove database-url-params) (distinct)) params)})
    {:issue :scheme}))

(defn- inherited [defaults {:keys [sslmode] :as own}]
  (cond-> (apply dissoc defaults (keys own))
    (and sslmode (not (postgres/verifying-ssl-modes sslmode))) (dissoc :sslrootcert)))

(defn- connection-config [settings defaults]
  (let [url                       (:url settings)
        separate                  (select-keys settings connection-settings)
        {from-url :settings
         :keys    [ignored issue]} (when-not (str/blank? url) (parse-database-url url))
        own                       (merge separate from-url)
        shared                    (inherited defaults own)]
    {:connection         (merge (zipmap connection-settings (repeat nil)) shared own)
     :inherited          (keys shared)
     :from-database-url  (set (keys from-url))
     :set-twice          (filterv #(not (str/blank? (separate %))) (sort (keys from-url)))
     :database-url-issue issue
     :ignored-url-params (or ignored [])}))

(def ^:private ignored-libpq-settings
  ["PGHOSTADDR" "PGSERVICE" "PGSERVICEFILE" "PGOPTIONS" "PGAPPNAME" "PGCONNECT_TIMEOUT" "PGCLIENTENCODING"
   "PGSSLCERT" "PGSSLKEY" "PGSSLCERTMODE" "PGSSLCRL" "PGSSLCRLDIR" "PGSSLSNI" "PGSSLNEGOTIATION"
   "PGSSLMINPROTOCOLVERSION" "PGSSLMAXPROTOCOLVERSION" "PGREQUIRESSL" "PGREQUIREPEER" "PGREQUIREAUTH"
   "PGCHANNELBINDING" "PGGSSENCMODE" "PGGSSLIB" "PGGSSDELEGATION" "PGKRBSRVNAME" "PGTARGETSESSIONATTRS"
   "PGLOADBALANCEHOSTS"])

(defn- file-contents [path]
  (when-not (str/blank? path)
    (try (slurp path)
         (catch Exception _ ::unreadable))))

(defn- trimmed-contents [path]
  (let [contents (file-contents path)]
    (cond-> contents (string? contents) str/trim)))

(defn- token-settings [{:keys [token token-file]}]
  {:inline    token
   :file      token-file
   :from-file (trimmed-contents token-file)})

(defn- resolved-token [{:keys [inline from-file]}]
  (cond (not (str/blank? inline)) inline
        (string? from-file)       from-file))

(defn- proxy-setting [env]
  (first (for [name  ["HTTPS_PROXY" "https_proxy"]
               :let  [value (env name)]
               :when (not (str/blank? value))]
           {:name name :value (str/trim value)})))

(defn- proxy-for [url setting]
  (when (and setting (str/starts-with? url "https://"))
    (let [parsed (sender/parse-proxy (:value setting))]
      (when-not (:issue parsed) parsed))))

(defn- mode-dir [env mode]
  (some->> (mode-directories mode) (io/file (or (env "PGCUSTARD_DATA_DIR") "pgcustard-collector"))))

(defn- collector-config [env mode]
  (let [url   (str/replace (or (env "PGCUSTARD_URL") default-url) #"/+$" "")
        proxy (proxy-setting env)]
    {:mode          mode
     :url           url
     :proxy-setting proxy
     :proxy         (proxy-for url proxy)
     :log-level     (env "PGCUSTARD_LOG_LEVEL")}))

(defn- database-config [settings defaults database-dir]
  (let [tokens (token-settings settings)]
    (merge (connection-config settings defaults)
           {:token-settings tokens
            :token          (resolved-token tokens)
            :database-dir   database-dir
            :payloads       (some-> database-dir (io/file "payloads"))})))

(defn- settings-from [names lookup]
  (into {} (filter (comp some? val)) (update-vals names lookup)))

(defn- unread-env-settings [env]
  (filterv #(not (str/blank? (env %))) ignored-libpq-settings))

(defn config [env mode]
  (merge (collector-config env mode)
         (database-config (settings-from env-names env) {} (mode-dir env mode))
         {:names            env-names
          :ignored-settings (unread-env-settings env)}))

(defn- listed-database-config [env mode defaults {:keys [name settings]}]
  (let [database (database-config (settings-from databases-file-names settings)
                                  defaults
                                  (some-> (mode-dir env mode) (io/file "databases" name)))]
    (merge (collector-config env mode)
           database
           {:name             name
            :names            (merge databases-file-names (select-keys env-names (:inherited database)))
            :ignored-settings (vec (sort (remove (set (vals databases-file-names)) (keys settings))))})))

(defn- set-outside-databases-file [env]
  (for [env-name (sort (vals (apply dissoc env-names shareable-settings)))
        :when    (not (str/blank? (env env-name)))]
    {:issue :set-outside-file :setting env-name}))

(defn- reused-tokens [databases]
  (for [[_ sharing] (group-by :token (remove (comp str/blank? :token) databases))
        :when       (next sharing)]
    {:issue :reused-token :names (mapv :name sharing)}))

(defn- listed-configs [env mode path contents]
  (let [{:keys [databases issues]} (if (= ::unreadable contents)
                                     {:issues [{:issue :unreadable-file :path path}]}
                                     (databases-file/parse contents))
        defaults                   (settings-from (select-keys env-names shareable-settings) env)
        configs                    (mapv #(listed-database-config env mode defaults %) databases)]
    {:databases        configs
     :ignored-settings (unread-env-settings env)
     :issues           (concat issues
                               (set-outside-databases-file env)
                               (when (= :live mode) (reused-tokens configs)))}))

(defn configs [env mode]
  (let [path (env "PGCUSTARD_DATABASES_FILE")]
    (if-let [contents (file-contents path)]
      (listed-configs env mode path contents)
      {:databases [(config env mode)]})))

(defn only-database [{:keys [databases] :as configs} wanted]
  (let [matching (filterv #(= wanted (:name %)) databases)]
    (cond
      (empty? databases)                          configs
      (and (nil? wanted) (= 1 (count databases))) configs
      (seq matching)                              (assoc configs :databases matching)
      :else                                       (-> (assoc configs :databases [])
                                                      (update :issues conj {:issue  :no-such-database
                                                                            :wanted wanted
                                                                            :names  (keep :name databases)})))))

(defn- sends-securely? [url]
  (let [^URI uri (try (URI. url) (catch Exception _ nil))]
    (boolean (and uri
                  (or (= "https" (.getScheme uri))
                      (and (= "http" (.getScheme uri)) (local-hosts (.getHost uri))))))))

(def ^:private database-url-parts
  {:host        "the host"
   :port        "the port"
   :database    "the database name"
   :user        "the user"
   :password    "the password"
   :sslmode     "sslmode"
   :sslrootcert "sslrootcert"})

(defn- connection-problem [names from-database-url {:keys [setting issue value]}]
  (let [named (fn [k] (if (from-database-url k)
                        (str (database-url-parts k) " in " (names :url))
                        (names k)))]
    (case [setting issue]
      [:host :not-set]                     (str (names :host) " isn't set")
      [:host :invalid]                     (str (named :host) " isn't a hostname or IP address")
      [:port :invalid]                     (str (named :port) " isn't a number from 1 to 65535")
      [:database :not-set]                 (str (names :database) " isn't set")
      [:database :invalid]                 (str (named :database) " can only contain letters, digits, and _ $ . -")
      [:user :not-set]                     (str (names :user) " isn't set")
      [:sslmode :not-set]                  (str (names :sslmode) " isn't set (it must be verify-full, verify-ca, require, or disable)")
      [:sslmode :invalid]                  (str (named :sslmode) " must be verify-full, verify-ca, require, or disable")
      [:sslmode :verify-ca-needs-root]     (str (if (from-database-url :sslmode)
                                                  (str "sslmode verify-ca in " (names :url))
                                                  (str (names :sslmode) " verify-ca"))
                                                " needs " (names :sslrootcert) " set to the certificate authority to trust")
      [:sslrootcert :empty]                (str (named :sslrootcert) " is set but empty")
      [:sslrootcert :needs-verifying-mode] (str (named :sslrootcert) " needs "
                                                (if (from-database-url :sslmode) "sslmode" (names :sslmode))
                                                " verify-full or verify-ca")
      [:sslrootcert :unreadable]           (str (named :sslrootcert) " isn't a readable file: " value))))

(defn- connection-problems [{:keys [connection names from-database-url set-twice database-url-issue]}]
  (if database-url-issue
    [(str (names :url) " must start with postgres:// or postgresql://")]
    (into (mapv #(str (names :url) " and " (names %) " both set " (database-url-parts %))
                set-twice)
          (map #(connection-problem names from-database-url %))
          (postgres/connection-issues connection))))

(defn- token-problem [names {:keys [inline file from-file]}]
  (let [inline? (not (str/blank? inline))
        file?   (not (str/blank? file))]
    (cond
      (and inline? file?)        (str (names :token) " and " (names :token-file) " are both set")
      inline?                    nil
      (not file?)                (str "neither " (names :token) " nor " (names :token-file) " is set")
      (= ::unreadable from-file) (str (names :token-file) " isn't a readable file: " file)
      (str/blank? from-file)     (str (names :token-file) " names an empty file: " file))))

(defn- proxy-problem [{:keys [name value]}]
  (case (:issue (sender/parse-proxy value))
    :invalid     (str name " must be host:port or http://host:port")
    :credentials (str name " includes a username or password, which the collector can't use")
    nil))

(defn- bracketed [database-name]
  (str "[" database-name "]"))

(defn- labeled [database-name text]
  (if database-name
    (str (bracketed database-name) " " text)
    text))

(defn- database-problems [{:keys [mode name names token-settings] :as config}]
  (map #(labeled name %)
       (cond-> (connection-problems config)
         (and (= :live mode) (token-problem names token-settings))
         (conj (token-problem names token-settings)))))

(defn- collector-problems [{:keys [mode url proxy-setting] :as config}]
  (cond-> []
    (and (not (str/blank? (:log-level config))) (nil? (log-level (:log-level config))))
    (conj "PGCUSTARD_LOG_LEVEL must be info, warn, or error")

    (and (= :live mode) (not (sends-securely? url)))
    (conj "PGCUSTARD_URL must start with https://, or http:// for localhost")

    (and (= :live mode) proxy-setting (proxy-problem proxy-setting))
    (conj (proxy-problem proxy-setting))))

(defn config-problems [config]
  (concat (database-problems config) (collector-problems config)))

(defn- databases-file-problem [{:keys [issue line name names setting path wanted]}]
  (let [on-line (str "PGCUSTARD_DATABASES_FILE line " line)]
    (case issue
      :unreadable-file     (str "PGCUSTARD_DATABASES_FILE isn't a readable file: " path)
      :no-databases        "PGCUSTARD_DATABASES_FILE doesn't list any databases"
      :setting-before-name (str on-line " is a setting, but comes before any [name]")
      :unreadable-line     (str on-line " isn't a [name], a setting=value, or a # comment")
      :unusable-name       (str on-line " has a name the collector can't use (up to 63 letters, digits, and _ . -, not starting with a dot)")
      :repeated-name       (str on-line " repeats the name " (bracketed name) " (upper and lower case count as the same)")
      :repeated-setting    (str on-line " sets " setting " for " (bracketed name) " a second time")
      :set-outside-file    (str setting " is set, but with PGCUSTARD_DATABASES_FILE it must be set for each database in that file instead")
      :reused-token        (str (str/join " and " (map bracketed names)) " have the same token, but each database needs its own")
      :no-such-database    (cond
                             (empty? names) "print only takes a name when PGCUSTARD_DATABASES_FILE is set"
                             (nil? wanted)  (str "print needs the name of one database: " (str/join ", " names))
                             :else          (str "PGCUSTARD_DATABASES_FILE doesn't list a database named " wanted ", only: " (str/join ", " names))))))

(defn problems [{:keys [databases issues]}]
  (concat (map databases-file-problem issues)
          (mapcat database-problems databases)
          (collector-problems (first databases))))

(defn- report! [{:keys [level message]}]
  (if (= :error level)
    (log/error message)
    (log/warn message)))

(defn- track! [runner k problem recovery]
  (let [previous (get @runner k)]
    (when (not= (:key previous) (:key problem))
      (swap! runner assoc k problem)
      (cond problem  (report! problem)
            previous (log/info recovery)))))

(def ^:private section-names
  {"database" "database metrics" "tables" "table metrics" "indexes" "index metrics" "queries" "query metrics"})

(defn- section-name [section]
  (get section-names section section))

(defn- collection-problem [collected error]
  (cond
    error
    {:key     (if (errors/unreachable? error) :unreachable (errors/error-message error))
     :level   :warn
     :message (str "collection failed - " (errors/error-message error))}

    (:failure collected)
    (let [{:keys [section] failure :error} (:failure collected)]
      {:key     [section (errors/sql-state failure)]
       :level   :warn
       :message (str "collection stopped at " (section-name section) " - " (errors/error-message failure))})))

(defn- sending-problem [url {:keys [outcome status code error]}]
  (when (= :retry-later outcome)
    (let [reply (fn [level message] {:key [status code] :level level :message message})]
      (cond
        error
        {:key     :unreachable
         :level   :warn
         :message (str "can't reach pgCustard, so payloads are being kept to send later - " error)}

        (= "invalid_token" code)
        (reply :error "pgCustard doesn't recognize the token (it may have been revoked), so payloads will be kept until it's replaced")

        (= "monitoring_off" code)
        (reply :error "monitoring is off for this database in pgCustard, so payloads are being kept in case it's switched on")

        (= "not_subscribed" code)
        (reply :warn "pgCustard recognizes the token, but your organization hasn't subscribed yet, so payloads are being kept to send once it does")

        (= "subscription_inactive" code)
        (reply :error "your organization's pgCustard subscription isn't active, so payloads are being kept in case it's restarted")

        (= "ahead_of_server_clock" code)
        (reply :warn "this machine's clock is over a minute ahead of pgCustard's, so the payload will be resent soon")

        (= "unsupported_payload_version" code)
        (reply :error (str "pgCustard no longer accepts payload version " payload/version " from collector "
                           payload/collector-version ", so payloads will be kept until the collector is upgraded"))

        (= 200 status)
        (reply :error (str url " replied 200 but doesn't look like pgCustard, so payloads are being kept to send later; check PGCUSTARD_URL and any proxy in between"))

        :else
        (reply :warn (str "pgCustard replied " status (some->> code (str " ")) ", so payloads are being kept to send later"))))))

(defn- history-file [database-dir]
  (io/file database-dir "history.json"))

(defn- millis [nanos]
  (str (quot nanos 1000000) "ms"))

(defn- collection-summary [{:keys [collected error held?]} nanos]
  (cond
    held?                "collection paused after a refused login"
    error                (str "collection failed after " (millis nanos))
    (:failure collected) (str "collection stopped at " (section-name (get-in collected [:failure :section])) " after " (millis nanos))
    :else                (str "collected in " (millis nanos))))

(defn- spool-summary [mode sent waiting]
  (if (= :live mode)
    (str (when (pos? sent) (str sent " sent, ")) waiting " waiting")
    (str waiting " kept for the dry run")))

;; Encoding needs several times a payload's size in heap, so databases take turns
(def ^:private encoding-lock (Object.))

(defn tick! [{:keys [mode database-dir payloads url] :as ctx} runner ^Instant now]
  (let [history                                 (:history @runner)
        collect!                                (:collect! ctx)
        started                                 (System/nanoTime)
        {:keys [at collected error] :as result} (polling/outcome
                                                  (assoc ctx :collect! #(collect! (history/lookups history %)))
                                                  runner now)
        collecting-nanos                        (- (System/nanoTime) started)]
    (track! runner :collecting (collection-problem collected error) "collecting successfully again")
    (spool/add! payloads at (locking encoding-lock
                              (payload/gzip (payload/encode (Timestamp/from ^Instant at) (polling/reported result)))))
    (when collected
      (let [updated (history/record history at collected)]
        (history/save! (history-file database-dir) updated)
        (swap! runner assoc :history updated)))
    (spool/enforce-caps! payloads now spool/max-total-bytes)
    (let [sending (when (= :live mode)
                    (sender/send-pending! ctx))]
      (when sending
        (track! runner :sending (sending-problem url sending) "sending successfully again"))
      (log/info (str (collection-summary result collecting-nanos) ", "
                     (spool-summary mode (:sent sending 0) (count (spool/pending payloads))))))))

(defn- current-instant []
  (.truncatedTo (Instant/now) ChronoUnit/MILLIS))

(defn- next-due [due now]
  (+ due (* interval-ms (inc (quot (- now due) interval-ms)))))

(defn- exit! [status & problems]
  (doseq [problem problems]
    (log/error problem))
  (System/exit status))

(defn- describe-start [{:keys [mode url connection proxy]}]
  (str "pgCustard collector " (or payload/collector-version "(no version)") " started, collecting from "
       (postgres/endpoint connection) " every " (quot interval-ms 1000) "s"
       (if (= :live mode)
         (str " and sending to " url (some->> proxy sender/proxy-address (str " through the proxy at ")))
         " for a dry run, so nothing will be sent")))

(def ^:private likely-settings
  {"token" "pgcustard_token" "token_file" "pgcustard_token_file" "database" "dbname"})

(defn- warn-of-ignored-settings! [{:keys [ignored-settings ignored-url-params names]}]
  (doseq [setting ignored-settings]
    (log/warn (str setting " is set, but the collector doesn't read it, so it has no effect"
                   (some->> (likely-settings setting) (format " (you probably want %s)")))))
  (doseq [param ignored-url-params]
    (log/warn (str (names :url) " includes " param ", but the collector doesn't read it, so it has no effect"))))

(defn- checked [{:keys [databases] :as configs}]
  (warn-of-ignored-settings! configs)
  (doseq [database databases]
    (log/with-context {:database (:name database)}
      (warn-of-ignored-settings! database)))
  (when-let [problems (seq (problems configs))]
    (apply exit! 2 problems))
  databases)

(defn- lock-data-dir! [mode-dir databases]
  (try (spool/prepare! mode-dir)
       (doseq [{:keys [payloads]} databases]
         (spool/prepare! payloads))
       (spool/lock! (io/file mode-dir "lock"))
       (catch AccessDeniedException e
         (exit! 2 (str "can't write to " (.getFile e) ", so the collector is stopping")))))

(defn- collect-forever! [{:keys [database-dir connection] :as ctx} lock first-due]
  (let [db-spec (postgres/data-source connection {:socket-timeout-s postgres/monitored-socket-timeout-s})
        runner  (atom {:lock lock :history (history/load-state (history-file database-dir))})
        ctx     (assoc ctx
                       :collect!       (polling/collector (atom nil) db-spec)
                       :probe!         (polling/prober db-spec)
                       :now!           current-instant
                       :retry-pause-ms polling/retry-pause-ms
                       :spacing-ms     send-spacing-ms)]
    (log/info (describe-start ctx))
    (Thread/sleep (long (max 0 (- first-due (System/currentTimeMillis)))))
    (loop [due first-due]
      (let [following (+ due interval-ms)]
        (try (tick! (assoc ctx :send-until-ms following) runner (current-instant))
             (catch Exception e
               (log/error (str "an unexpected error interrupted this collection, so the collector will try again in "
                               (quot interval-ms 1000) "s - " (errors/error-message e)))))
        (let [now  (System/currentTimeMillis)
              next (next-due due now)]
          (Thread/sleep (long (- next now)))
          (recur (long next)))))))

(defn- start! [mode]
  (let [env       #(System/getenv %)
        databases (checked (configs env mode))
        mode-dir  (mode-dir env mode)
        lock      (or (lock-data-dir! mode-dir databases)
                      (exit! 2 (str "another collector is already using " (.getPath ^File mode-dir) ", so this one is stopping")))
        started   (System/currentTimeMillis)
        stopped   (promise)]
    (doseq [[i database] (map-indexed vector databases)]
      (future
        (try (log/with-context {:database (:name database)}
               (collect-forever! database lock (+ started (quot (* i interval-ms) (count databases)))))
             (catch Throwable t
               (deliver stopped t)))))
    (throw @stopped)))

(defn- print-once! [database-name]
  (let [[database] (checked (only-database (configs #(System/getenv %) :print) database-name))]
    (log/with-context {:database (:name database)}
      (collect-once/print-payload! (:connection database)))))

(defn- log-line [{:keys [level msg_ ?err ^Date instant context]}]
  (str (.toInstant instant) " " (str/upper-case (name level)) " " (labeled (:database context) (force msg_))
       (when ?err
         (str " - " (errors/error-message ?err)))))

(defn- configure-logging! [level]
  (log/set-config! (assoc log/default-config
                          :min-level level
                          :output-fn log-line
                          :appenders {:stderr (log/println-appender {:stream :std-err})})))

(defn -main [& [command database-name]]
  (configure-logging! (or (log-level (System/getenv "PGCUSTARD_LOG_LEVEL")) :info))
  (case command
    "run"     (start! :live)
    "dry-run" (start! :dry-run)
    "print"   (System/exit (print-once! database-name))
    (exit! 2 "expected a command: run (collect and send), dry-run (collect without sending), or print (collect once, print the payload, and don't send it)")))
