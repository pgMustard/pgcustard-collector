(ns pgcustard.databases-file
  (:require [clojure.string :as str]))

(def ^:private name-line #"\[(.*)\]")

(def ^:private setting-line #"([^=]*?)\s*=\s*(.*)")

(def ^:private usable-name #"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,62}")

(defn- same-name? [a b]
  (= (str/lower-case a) (str/lower-case b)))

(defn- add-database [{:keys [databases] :as parsed} name report]
  (let [added (update parsed :databases conj {:name name :settings {}})]
    (cond
      (not (re-matches usable-name name))           (report added {:issue :unusable-name})
      (some #(same-name? name (:name %)) databases) (report added {:issue :repeated-name :name name})
      :else                                         added)))

(defn- add-setting [{:keys [databases] :as parsed} setting value report]
  (let [{:keys [name settings]} (peek databases)]
    (cond
      (empty? databases)           (report parsed {:issue :setting-before-name})
      (contains? settings setting) (report parsed {:issue :repeated-setting :name name :setting setting})
      :else                        (assoc-in parsed [:databases (dec (count databases)) :settings setting] value))))

(defn- add-line [parsed [line-number line]]
  (let [text              (str/trim line)
        report            (fn [parsed issue] (update parsed :issues conj (assoc issue :line line-number)))
        [_ name]          (re-matches name-line text)
        [_ setting value] (re-matches setting-line text)]
    (cond
      (or (= "" text) (str/starts-with? text "#")) parsed
      name                                         (add-database parsed (str/trim name) report)
      (not (str/blank? setting))                   (add-setting parsed setting value report)
      :else                                        (report parsed {:issue :unreadable-line}))))

(defn parse [text]
  (let [{:keys [databases issues] :as parsed} (reduce add-line
                                                      {:databases [] :issues []}
                                                      (map-indexed (fn [i line] [(inc i) line]) (str/split-lines text)))]
    (cond-> parsed
      (and (empty? databases) (empty? issues)) (update :issues conj {:issue :no-databases}))))
