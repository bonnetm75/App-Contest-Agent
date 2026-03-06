# Pitch 3 minutes — Agentic Field Asset Management & Predictive Maintenance
**Brick-Con Challenge 2026 · Energy & Utilities**

---

## [0:00 — 0:30] Ouverture
**Action : App ouverte sur l'onglet "Context" — hero animé visible**

> "Imaginez : vous gérez une flotte de dizaines d'assets industriels, répartis sur des sites distants.
> Chaque nuit, des milliers de mesures remontent — vibrations, températures, pression.
> Mais dans la plupart des organisations, tout ce signal se perd dans des silos.
> On attend la panne pour réagir."

---

## [0:30 — 1:00] Le problème
**Action : Scroller doucement — faire apparaître les 3 cartes**

> "C'est trois problèmes concrets que vivent les équipes terrain aujourd'hui."

**-> Pointer "The Preventive Waste" :**
> "On change des pièces qui n'en avaient pas besoin. Ou pire — on arrive après la panne."

**-> Pointer "The Context Gap" :**
> "Le technicien arrive sur site. Il n'a pas la bonne version du manuel pour ce numéro de série. Mission avortée."

**-> Pointer "Resource Strain" :**
> "Les techniciens spécialisés sont rares. Un déplacement inutile, c'est une journée perdue."

---

## [1:00 — 1:30] La réponse Databricks
**Action : Scroller vers "From raw telemetry to autonomous action", puis vers les noeuds d'architecture**

> "Databricks répond à ça en unifiant toute la donnée — IoT, historiques, manuels PDF —
> dans une Single Source of Truth."

**-> Survoler "IoT Sensors" (tooltip s'ouvre : fichier JSON brut) :**
> "Voici le signal brut : timestamp, asset_id, vibration, température.
> Ça rentre dans un Volume Unity Catalog."

**-> Survoler "Lakeflow Pipeline" (tooltip : screenshot pipeline) :**
> "Lakeflow transforme ça en Bronze, Silver, Gold.
> Anomaly detection automatique à chaque run."

**-> Survoler "Delta Lake" (tooltip : screenshot Unity Catalog) :**
> "8 tables gouvernées, lineage complet,
> accessibles depuis n'importe quel outil Databricks."

**-> Survoler "AI Agent" (tooltip : screenshot MLflow) :**
> "Et quand une anomalie critique est détectée, un agent Claude 3.7 Sonnet se déclenche.
> Pas pour envoyer une alerte. Pour générer un ordre de travail complet."

---

## [1:30 — 2:15] La démo
**Action : Cliquer sur "Work Orders" dans la sidebar**

> "Voilà ce que reçoit l'opérateur. Des work orders générés automatiquement par l'agent —
> avec le diagnostic de cause racine, les pièces nécessaires, et les étapes d'intervention."

**-> Pointer un work order "Critical" :**
> "Asset ID, failure type, tout est pré-renseigné.
> Le technicien n'a plus qu'à exécuter."

**Action : Cliquer sur "Asset Health" dans la sidebar**

> "Et pour le manager de flotte, une vue consolidée santé sur 24h —
> health score par asset, anomaly rate, criticité."

---

## [2:15 — 2:45] Temps réel
**Action : Cliquer sur "Live Status" dans la sidebar**

> "Ce qui rend ça opérationnel, c'est le temps réel.
> Cette vue tourne sur Lakebase — PostgreSQL serverless Databricks.
> Les techniciens mettent à jour l'état d'un asset depuis le terrain."

**Action : Cliquer sur "Edit" d'un asset en alerte, changer l'état en "maintenance", sauvegarder**

> "L'update s'écrit directement en base.
> L'équipe centrale voit l'état de la flotte en temps réel, sans infrastructure externe."

---

## [2:45 — 3:00] Cloture
**Action : Optionnel — survoler le noeud "Field App" dans l'architecture**

> "Ce qu'on a déployé ici tient en une seule plateforme :
> Lakeflow pour la data,
> Delta Lake + Unity Catalog pour la gouvernance,
> Claude via Model Serving pour le raisonnement,
> Lakebase pour le transactionnel,
> et Databricks Apps pour le front.
> Zéro infrastructure externe.
>
> C'est ça la proposition Databricks :
> amener l'IA à la donnée, pas l'inverse."

---

## Résumé des clics

| Temps | Action |
|-------|--------|
| 0:00  | App ouverte sur **Context** (hero visible) |
| 0:30  | Scroll -> 3 cartes problème |
| 1:00  | Scroll -> stats -25% / hover noeuds archi |
| 1:30  | Clic **Work Orders** |
| 1:50  | Clic **Asset Health** |
| 2:15  | Clic **Live Status** |
| 2:25  | Edit un asset -> save |
| 2:45  | Retour archi ou cloture |

---

## Messages clés a retenir

- **Le problème** est universel dans les industries avec des assets terrain : maintenance reactive, contexte manquant, techniciens sous-utilises
- **La differentiation Databricks** : tout sur une seule plateforme unifiee, pas d'ETL vers un data warehouse externe, pas de service ML separe
- **L'agent ne remplace pas le technicien** — il lui donne le bon contexte avant qu'il parte sur site
- **Lakebase** : PostgreSQL serverless directement dans Databricks, zero ops, perfect pour le temps reel applicatif
- **Databricks Apps** : le front est aussi sur Databricks — un seul environnement de A a Z
