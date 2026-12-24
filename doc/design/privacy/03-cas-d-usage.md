# Cas d'usage : extraire une base de production pour le poste de dev

Statut : décrit l'état implémenté. L'exemple est une application inventée, une ligue sportive ; le test `library/test/privacy/usecase/realistic.test.ts` le joue de bout en bout.

Le besoin : « tout pseudonymiser, garder les relations, données fausses ». Une base de dev où chaque référence joint encore, où les copies d'une même valeur coïncident, où les index uniques tiennent et où la chaîne de migrations repart, sans qu'aucune valeur réelle ne survive.

## 1. Annoter

Tout se déclare dans les schémas de l'application, avec `@diister/mongodbee/privacy`.

| Ce qu'on a | Ce qu'on écrit | Exemple |
|---|---|---|
| une collection dont chaque document est une personne | `_id: personId("user")` | `+users`, `player` (`{ of: ["user", "guest_profile"] }`) |
| un `_id` en `refId` (pas `dbId`) qui est une personne | métadonnée `{ kind: "person", of: [] }` posée à la main (il n'y a pas de `personId` pour `refId`) | `guest_profile` |
| une valeur qui doit coïncider partout pour une même personne | `personal(s, { role: "direct", space: "email", consistent: "person" })` | `+users.email`, `guest_profile.email`, `+letters.to` |
| un identifiant stocké en `v.string()` | `personal(s, { role: "technical", treatment: { extract: "remap" } })` | `+letters.toUserId` |
| du vocabulaire fixe sur lequel on joint | `notPersonal(s, raison)` | `delegate.role`, `question.key`, `AnswerSchema.kind` |
| un type de pure configuration, sans donnée de personne | `_id: notPersonal(id, raison, { strict: "keep" })` : tout est gardé, les ids restent remappés | rôles, gabarits, réglages |
| un champ dérivé qu'on veut recalculer | `personal(s, { role: "derived" })` + `privacy.recompute` | un hash de mot de passe |
| un enregistrement libre `{ kind, value, by }` | `dynamic(v.record(...))` + un `resolveDynamic` qui lit `kind` | `player.fields` |

Les deux crochets vivent dans l'application et se branchent dans `mongodbee.config.ts` :

```ts
import { recompute, resolveDynamic } from "./privacy.ts";
export default defineConfig({ ..., privacy: { resolveDynamic, recompute } });
```

Le résolveur renvoie, par type de réponse, la classification de `value` et de `by.ref` : `email`, `phone`, et `text` sur `firstname`/`lastname` vont dans les espaces partagés avec `+users` ; `number`, `boolean`, `date`, `choice` et `choices` sont gardés ; `player_link` est remappé ; tout le reste est faux.

Un `recompute` peut poser sur chaque compte le hash d'un mot de passe de dev connu. Il doit alors utiliser un sel fixe : avec un sel aléatoire, deux extraits du même secret ne seraient plus identiques.

**Les clés logiques en `v.string()` sont le vrai travail.** Le strict fausse toute chaîne non déclarée, alors qu'une application peut joindre sur des valeurs : le `role` d'une adhésion et la `key` d'un rôle, par exemple. Une seule oubliée suffit à vider une liste sur l'extrait. Un vérificateur de jointures ne voit que les ids `préfixe:ulid`, pas ces clés ; seul un appel réel à l'application les attrape.

**Les annotations doivent être gelées par une migration.** `extract` et `classify` lisent les schémas de la dernière migration, pas le code vivant. Quand les migrations sont des instantanés (`...parent.schemas`), sans migration de gel, les annotations sont invisibles. Une migration sans opération suffit :

```ts
export default migrationDefinition(id, "privacy_annotations", { parent, schemas, migrate: (m) => m.compile() });
```

où `schemas` est l'instantané annoté, écrit dans la migration ou à côté d'elle.

## 2. Lancer

```bash
mongodbee classify                       # strict par défaut, lit la dernière migration ; 0 erreur exigé
export PRIVACY_SECRET=...                    # garder le secret = extraits reproductibles
mongodbee extract --from-db prod_copy --to-db dev_extract --secret env:PRIVACY_SECRET
mongodbee extract ... --shift-days 30     # décalage explicite ; sans l'option, le strict applique un décalage tiré du secret
mongodbee status                         # sur la base cible : toutes les migrations appliquées, à jour
```

La cible doit être vide. L'extrait crée collections, validateurs et index, recalcule les champs `computed`, et baseline le registre à la dernière migration.

## 3. Ce qui sort

| Gardé | Faux, cohérent | Faux, au hasard | Recalculé |
|---|---|---|---|
| comptes par collection, type et scope ; types de configuration entiers ; picklists, booléens ; vocabulaire déclaré ; dates décalées | ids remappés partout, même dans les charges non typées (préfixe, forme ULID et ordre gardés) ; emails, prénoms et noms identiques pour une même personne dans toutes les collections ; emails uniques | toute autre chaîne : textes libres, noms de clubs, aperçus d'emails, textes chiffrés, adresses | champs du `recompute` ; champs `computed` |

Le test vérifie, sur la cible :

- mêmes comptes par collection, type et scope ;
- chaque référence qui joint dans la source joint dans la cible ;
- les miroirs coïncident : `player` ↔ `+users` et `player` ↔ `guest_profile` sur email, prénom et nom ; `+letters.to` ↔ `+users` ;
- les emails des comptes sont uniques et chaque document passe le validateur de sa collection ;
- aucune valeur personnelle de la source n'apparaît, seule ou dans un texte plus long ;
- même secret : base identique ; autre secret : aucun email commun ; `--shift-days 30` : dates à +30 j exactement, jointures intactes ;
- les collections s'ouvrent avec mongodbee : un joueur se retrouve par `holder.userId` et les observations se paginent.

## 4. Limites

- **Les clés logiques non déclarées cassent en silence.** Voir plus haut : elles restent invisibles tant qu'aucune donnée ne les exerce.
- **`v.lazy` n'est pas classé** : les champs sous un schéma récursif sont vus par la marche mais absents du plan, donc régénérés. Une valeur libre à cet endroit serait remplacée même dans un type gardé.
- **Les faux emails suivent la regex du schéma**, pas `v.email()` : valides, mais illisibles quand la regex est large.
- **Une source qui viole ses propres index uniques fait échouer l'extrait** : il refuse, bruyamment et sans rien laisser. Il faut dédoublonner la source.
- **Les noms faux sortent du même dictionnaire que les vrais** : un « Michel » réel peut réapparaître comme faux d'une autre personne. Pas de lien, mais une recherche mot à mot sur les prénoms donne des faux positifs.
- **Une migration de gel qui importe les schémas vivants change avec eux.** Il faut la figer en instantané avant de la committer.
- Toute la base est chargée en mémoire.
