<a className="gh-badge" href="https://datahub.io/core/crime-uk"><img src="https://badgen.net/badge/icon/View%20on%20datahub.io/orange?icon=https://datahub.io/datahub-cube-badge-icon.svg&label&scale=1.25" alt="badge" /></a>

Twelve of the UK's local police forces still call themselves a constabulary. The 44 territorial police forces listed on police.uk: 39 in England, four in Wales and the Police Service of Northern Ireland. Each force's police.uk identifier and full name, checked every month against the police.uk API. Scottish forces and the British Transport Police are not in the list.

This package does not hold crime figures. Use the identifiers to get them from [data.police.uk](https://data.police.uk/), which has street-level crimes, outcomes and stop and search records by force and month as [downloads](https://data.police.uk/data/) and through an [API](https://data.police.uk/docs/). The columns in those files are explained on its [about page](https://data.police.uk/about/).

## Data

- `data/forces.csv`: one row per force, with its police.uk identifier and full name.
- `data/forces.json`: the same list as JSON.

## Source and licence

The list comes from the [police.uk list of forces](https://data.police.uk/docs/method/forces/). Police.uk publishes its data under the [Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/). This package is offered under the [Public Domain Dedication and License](https://opendatacommons.org/licenses/pddl/1-0/).

## Update

A scheduled job runs `npm run scrapelinks` and `npm run scrapeforces` each month and saves any change.
