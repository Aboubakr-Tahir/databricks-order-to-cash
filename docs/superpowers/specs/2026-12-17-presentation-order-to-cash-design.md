# De la commande à l’encaissement avec Databricks

Proposition de présentation en français pour les étudiants en data engineering et leur professeur. Version du 17 décembre 2026, à valider.

## Ce que la salle doit retenir

Une facture de 10 000 MAD passe de « ouverte » à « partiellement payée », puis à « payée ». Une extraction de son dernier état peut masquer le premier règlement. Montrer comment retrouver cet événement, vérifier les comptes et éviter les erreurs de rattachement dans le rapport.

L’équipe a choisi l’approche hybride. Une présentation chronologique aurait bien montré la configuration Azure mais pris trop de temps sur les résultats. Un parcours strictement technique aurait facilité la lecture du pipeline mais laissé la question métier au second plan. Le cas de la facture permet de relier chaque choix technique à une conséquence mesurable.

**36 slides en 12 min 30, suivies de 2 min 30 de démonstration en direct.** La présentation utilise uniquement des captures et des schémas jusqu’à la dernière slide. Le temps de démonstration est inclus dans les 15 minutes. Les minutages sont des plafonds à répéter.

## Sources et règles de lecture

Le dossier local `presentation/` conserve le PPTX brut de 43 slides, intact. Créer la version de diffusion séparément. Toutes les ressources sont sous `presentation/assets/`. Les numéros « source » renvoient à `original/slide-NN.png` et les numéros en première colonne à la future présentation. Les liens vers les ressources locales n’impliquent pas leur publication sur GitHub.

- **Graphique** désigne une illustration, un schéma ou un graphique de données que je créerai. **Capture** désigne une preuve réelle. **Les deux** associe une explication visuelle et un extrait agrandi.
- Les captures Databricks et Power BI déjà recueillies sont identifiées par leur nom. Pour les autres, je prendrai les captures indiquées, en conservant les originaux séparés des extraits de projection.
- Format 16:9. Reprendre le bleu marine et le turquoise du rapport. Une affirmation et une zone de lecture principale par slide. Utiliser le cuivre, le gris et l’or pour les trois couches, avec leur nom écrit. Garder le texte oral dans les notes. Préférer une ligne de résultat lisible au fond de la salle à un écran entier illisible.
- Exclure adresses personnelles, URL privées, jetons, identifiants de connexion, chemins personnels et notifications. Aucun écran d’authentification. Aucun chiffre inventé. Identifier les exemples et les résultats observés. Ne pas simuler une interface ni présenter un résultat historique comme un rafraîchissement CDC.

## Découpage et plan de prises de vue

### 1. Le cas métier · 1 min 10

| N° | Durée | Titre et visuel | Source et message à défendre |
|---|---:|---|---|
| 01 | 10 s | **Graphique** · De la commande à l’encaissement | Créer un fil commande → facture → paiement. Titre, équipe et établissement si fournis. |
| 02 | 20 s | **Graphique** · Qui produit les données ? | Six étapes sur trois bandes CRM, ERP et SAP. Situer l’opportunité, la commande, la livraison et les règlements. |
| 03 | 20 s | **Les deux** · Combien reste-t-il à encaisser ? | Recadrer l’encours de la source 42, 118,75 M MAD. Relier la question aux trois sources par un schéma. Chiffre historique. |
| 04 | 20 s | **Graphique** · Une facture, deux règlements | Courbe en escalier du solde 10 000 → 6 000 → 0 MAD. Annoter les paiements de 4 000 et 6 000. Le cas vient du simulateur. |

### 2. L’architecture · 1 min 35

| N° | Durée | Titre et visuel | Source et message à défendre |
|---|---:|---|---|
| 05 | 25 s | **Graphique** · Deux chemins vers le même modèle analytique | Dessiner la base originale et sa copie isolée. Branche batch Python et branche WAL → Debezium → HTTP → Parquet. Distinguer Docker, Landing, Delta et Power BI. |
| 06 | 15 s | **Capture** · D’Azure au pilote Free Edition | Source 8 ou 10 pour le déploiement initial, nouvelle capture de l’en-tête Free Edition via Playwright. Source 17 en réserve. Expliquer le coût et les volumes gérés. |
| 07 | 20 s | **Les deux** · 13 tables pour simuler trois systèmes | Dessiner CRM 2, ERP 6, SAP 5. Capturer le GROUP BY par schéma dans psql. Séparer les 13 tables métier de la table d’audit. |
| 08 | 15 s | **Capture** · Quatre services isolés | Terminal Fedora, sortie filtrée de `scripts/cdc-test ps` avec service et état. PostgreSQL, Debezium, receiver, scheduler. |
| 09 | 20 s | **Les deux** · Où retrouver la donnée ? | Source 21 et nouvelle vue Catalog Explorer. Annoter catalogue → schéma → table ou volume. Distinguer les tables partagées des schémas par exécution. |

### 3. Du batch à la capture des changements · 2 min 45

| N° | Durée | Titre et visuel | Source et message à défendre |
|---|---:|---|---|
| 10 | 20 s | **Les deux** · Le premier chargement | Source 24, zoom fichiers Parquet. Flèche PostgreSQL → 13 fichiers → manifeste. 49 410 lignes au tout premier export. |
| 11 | 25 s | **Les deux** · Le watermark retient la dernière date traitée | Frise et extrait local de `data/checkpoints/watermarks.json` avec une seule table. Afficher le filtre `updated_at > dernier_seuil`. Le reçu conditionne l’avancement. |
| 12 | 25 s | **Graphique** · Ce que le dernier état ne raconte pas | Sur la même frise, montrer un seul relevé de la facture et les trois changements captés. Distinguer la facture des lignes de paiement séparées. |
| 13 | 25 s | **Les deux** · Lire le journal PostgreSQL | Dessiner WAL → décodage logique → Debezium. Capturer `SHOW wal_level` et le slot actif `otc_cdc` avec `pgoutput`. La publication sélectionne les tables, le slot conserve la position. |
| 14 | 20 s | **Capture** · Le règlement partiel apparaît dans le journal | Dans le buffer local, extraire du vrai Parquet les seuls champs op, table, identifiant et statuts avant/après de CDC-Trial01. Montrer OPEN → PARTIALLY_PAID. |
| 15 | 25 s | **Les deux** · Quand un lot est-il prêt ? | Capturer le dossier Landing CDC avec `events.parquet`, `manifest.json`, `_SUCCESS.json`. Tracer contrôle SHA-256 → publication du manifeste → validation Bronze → reçu. |
| 16 | 25 s | **Les deux** · Reprendre sans compter deux fois | Décision « reçu valide ? » puis court extrait de `09_cdc_events` avec MERGE sur event_id. Une relivraison identique est dédupliquée, un contenu contradictoire est bloqué. |

### 4. Transformation et modélisation · 2 min 35

| N° | Durée | Titre et visuel | Source et message à défendre |
|---|---:|---|---|
| 17 | 20 s | **Graphique** · Trois couches, trois responsabilités | Bronze conserve les événements, Silver fiabilise les entités, Gold alimente les analyses. Même facture dans les trois couches. |
| 18 | 25 s | **Les deux** · Reconstituer l’état à une séquence donnée | Frise des lots 1–4 puis 5–6. Capturer la sortie de `10_cdc_state` sur le run automatique. 49 491 événements initiaux, audit inclus, puis 51 événements supplémentaires. |
| 19 | 20 s | **Les deux** · Vérifier chaque ligne | Bifurcation acceptées/quarantaine et capture de la sortie de `03_data_quality`. 49 505 lignes métier acceptées et 0 rejet. Expliquer la différence entre événements et état courant. |
| 20 | 25 s | **Les deux** · Reconnaître le même client | Rapprochement des trois identifiants vers une fiche de référence. Capturer une seule identité commune dans `customer_identity_map` avec identifiants courts, sans attributs personnels. |
| 21 | 20 s | **Les deux** · Vérifier l’équilibre financier | Présenter facturé = paiements affectés + encours. Capturer la sortie de `05_business_entities` avec différence 0,00 MAD. |
| 22 | 25 s | **Les deux** · Une ligne de fait représente une ligne de commande | Dessiner une étoile avec date, client et produit. Extrait de `powerbi/22-modele.png`, source 38 en réserve. Distinguer les trois dimensions, sept faits et six agrégats. |
| 23 | 20 s | **Les deux** · Quelle version du client était valable ? | Dessiner deux intervalles SCD2 contigus et capturer deux versions d’une même clé métier dans Gold. Expliquer la jointure temporelle et les attributs historiques inconnus. |

### 5. Exploitation et preuves · 2 min 15

| N° | Durée | Titre et visuel | Source et message à défendre |
|---|---:|---|---|
| 24 | 25 s | **Les deux** · Séparer ingestion et reporting | Source 29 pour le batch. Utiliser `databricks/24-reporting-dag.png` en deux rangées ou `24-reporting-tasks.png`. Distinguer le job 09 puis le second job 10 → 03 à 08 → 11. |
| 25 | 25 s | **Les deux** · Capture continue, traitement périodique | Dessiner la boucle, la fin de transaction et le dernier lot confirmé. Capturer les logs réels du scheduler indiquant la séquence 6 déjà traitée. Attente de 15 minutes après chaque cycle. |
| 26 | 25 s | **Capture** · Comparer sans écraser le rapport existant | Playwright sur les dossiers `otc-main` et `otc-cdc`, extrait terminal de `git branch -vv`. Les dossiers isolent le code, les noms de schémas isolent les résultats. |
| 27 | 20 s | **Graphique** · Une clé renseignée peut être orpheline | Schéma avant et après fondé sur le correctif Git `6cedfbc`. Les ventes reprenaient des clés du Gold historique. Le calcul utilise désormais les versions de dimensions du même rejeu CDC. Montrer le lien rompu, puis le lien valide. Le comptage historique des orphelins manque, donc aucun chiffre avant correction. |
| 28 | 20 s | **Capture** · Vérifier les relations avant diffusion | Capture de la sortie du notebook 11 avec 16 tables, 235 colonnes et 18 relations. Compléter par les 24 tests CDC si la sortie est disponible ou reproductible dans une base jetable. |
| 29 | 20 s | **Graphique** · Le résultat financier reste cohérent | Comparer à date de rapport identique les runs initial et simulé du 7 décembre. 2 916 → 2 917 commandes, +10 000 MAD facturés et affectés, encours inchangé à 118 748 638,93 MAD. |

### 6. Power BI · 1 min 20

Les quatre captures de la VM proviennent du rapport historique ouvert dans Power BI Desktop. Afficher « Rapport historique · 2 916 commandes » et une question métier par page. Recadrer les panneaux d’édition. Ne pas prétendre avoir rafraîchi le projet CDC dans Desktop.

| N° | Durée | Titre et visuel | Source et message à défendre |
|---|---:|---|---|
| 30 | 20 s | **Capture** · Quel montant a été facturé ? | `powerbi/30-overview.png`, source 40 en réserve. Zoom sur les 520,63 M MAD facturés. |
| 31 | 20 s | **Capture** · Quelles opportunités deviennent des ventes ? | `powerbi/31-sales.png`, source 41 en réserve. Mettre en évidence le taux de gain de 70,02 %. |
| 32 | 20 s | **Capture** · Où les commandes se bloquent-elles ? | `powerbi/32-operational.png`, source 43 en réserve. Choisir l’entonnoir ou les statuts des commandes. |
| 33 | 20 s | **Capture** · Combien reste-t-il à encaisser ? | `powerbi/33-finance.png`, source 42 en réserve. Boucler avec la question de la slide 3 et expliquer le taux de recouvrement de 77,19 %. |

### 7. Conclusion et passage au direct · 50 s

| N° | Durée | Titre et visuel | Source et message à défendre |
|---|---:|---|---|
| 34 | 20 s | **Graphique** · Ce que le test a démontré | Trois résultats reliés au cas initial. 49 542 événements, 49 505 lignes métier acceptées, écart financier nul. |
| 35 | 20 s | **Graphique** · Limites du pilote | Deux priorités. Rejeu sur le pilote Spark limité à 200 000 événements et 64 Mio de fichiers compressés. Une connexion Power BI stable reste à construire. |
| 36 | 10 s | **Graphique** · Peut-on retrouver les deux règlements ? | Reprendre la courbe 10 000 → 6 000 → 0. Basculer vers les fenêtres déjà ouvertes, sans slide supplémentaire. |

## Préparation des visuels

Je propose de recueillir moi-même les vues manquantes dans le terminal local, le code, les résultats des notebooks et le catalogue via Playwright. Les références de chaque ligne indiquent la source prioritaire. Pour les vues absentes, privilégier une requête de lecture seule ciblée. Si aucun résultat vérifiable n’est disponible, montrer la règle exacte du code et retirer le chiffre correspondant. Pour la slide 29, comparer uniquement deux sorties aux mêmes dates de rapport. Pour la slide 23, un schéma d’intervalles explicitement illustratif peut accompagner le code de jointure si aucune paire de versions n’est accessible.

Je propose de conserver les images brutes hors de la version diffusée. Préparer des extraits anonymisés et agrandis, puis les incorporer au PPTX pour une projection hors ligne. Pour une slide mixte, relier un seul élément du schéma à un seul résultat visible. Par exemple, sur la slide 13, placer la chaîne WAL → Debezium au-dessus des lignes `logical` et `otc_cdc · pgoutput · actif`. Consigner les références des sources dans les notes, sans données de connexion. Vérifier chaque slide rendue et chronométrer la présentation complète avant livraison.

## Démonstration obligatoire · 2 min 30

Je propose une enquête en direct sur une seule facture déjà ingérée, `CDC-Trial01`. Les manipulations consistent à interroger les vraies données devant la salle. La démonstration et les répétitions restent en lecture seule. Le scheduler actif peut envoyer toute nouvelle écriture à Databricks et le cycle de reporting dépasse le créneau. Aucun lancement manuel, changement du scheduler ou ajout de facture prévu.

- **0–20 s** · Interroger la copie locale PostgreSQL sur la facture. Montrer son statut final PAID et demander comment retrouver les deux règlements.
- **20–50 s** · Filtrer le Parquet local de la séquence 6 sur cette facture et ses affectations. Les lignes 14, 24 et 32 montrent OPEN, PARTIALLY_PAID et PAID. Les lignes 22 et 30 montrent les deux affectations, 4 000 et 6 000 MAD. Ces cinq lignes ont été vérifiées localement.
- **50–90 s** · Exécuter une lecture dans Databricks sur `order_to_cash.bronze.cdc_events`. Filtrer la génération du test, `sequence = 6`, `source_table = 'sap.invoices'` et `record_id = 'CDC-Trial01'`. Trier par `row_index` et extraire les statuts de `payload`. Comparer avec les trois lignes locales.
- **90–120 s** · Montrer le run automatique 1122003372027480 et ses huit tâches réussies. Il s’agit de l’exécution qui a déjà produit le résultat.
- **120–150 s** · Interroger `order_to_cash.gold_cdc_auto_9b93a12c47625b76.fact_invoices` pour `invoice_id = 'CDC-Trial01'`. Afficher `total_amount`, `paid_amount`, `outstanding_amount` et `status`. Conclure sur les 10 000 MAD facturés et réglés, l’encours nul et le statut PAID.

Avant le passage, ouvrir les onglets, préparer et vérifier les requêtes en lecture seule et tester le partage d’écran. Si le réseau tombe ou si l’entrepôt SQL tarde à démarrer, conserver la manipulation locale en direct et utiliser les captures du run précédent pour la partie distante. Garder les captures de secours hors des 36 slides.

## Conditions de livraison

Après approbation, préparer un nouveau PPTX en français dans `presentation/`, les notes orales et les ressources locales. Les diagrammes seront originaux, fondés sur le code et les résultats vérifiés. Le choix précis des couleurs, des recadrages et de la typographie reste à la réalisation. Contrôler les 36 slides en 16:9, les sources, les textes, les notes et la lisibilité. Ne pas modifier le rapport source, envoyer les captures brutes sur GitHub, déclencher un job ni injecter des données au stade de la conception.
