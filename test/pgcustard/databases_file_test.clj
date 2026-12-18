(ns pgcustard.databases-file-test
  (:require [clojure.test :refer [deftest is testing]]
            [pgcustard.databases-file :as databases-file]))

(deftest databases-are-read-in-order
  (is (= {:databases [{:name "app" :settings {"host" "db.internal" "password" "a=b #c"}}
                      {:name "billing-2.eu" :settings {"host" "billing.internal"}}]
          :issues    []}
         (databases-file/parse "# ours\n\n[app]\r\nhost=db.internal\r\n  password = a=b #c  \n\n[ billing-2.eu ]\nhost=billing.internal\n"))))

(deftest a-file-that-cant-be-followed-says-where
  (doseq [[text issue] [["host=h\n[app]" {:issue :setting-before-name :line 1}]
                        ["\n\n[app]\nhost" {:issue :unreadable-line :line 4}]
                        ["[app]\n=h" {:issue :unreadable-line :line 2}]
                        ["[app]\nhost=a\nhost=b" {:issue :repeated-setting :name "app" :setting "host" :line 3}]
                        ["# nothing yet" {:issue :no-databases}]
                        ["" {:issue :no-databases}]]]
    (is (= [issue] (:issues (databases-file/parse text))) (pr-str text))))

(deftest a-name-has-to-work-as-a-folder-of-its-own
  (doseq [name ["" "." ".." "a/b" "../live" "a b" (apply str (repeat 64 "a"))]]
    (is (= [:unusable-name] (map :issue (:issues (databases-file/parse (str "[" name "]"))))) name))
  (testing "including where the file system ignores case"
    (is (= [{:issue :repeated-name :name "APP" :line 2}] (:issues (databases-file/parse "[app]\n[APP]"))))))
