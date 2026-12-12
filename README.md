<a className="gh-badge" href="https://datahub.io/core/crime-uk"><img src="https://badgen.net/badge/icon/View%20on%20datahub.io/orange?icon=https://datahub.io/datahub-cube-badge-icon.svg&label&scale=1.25" alt="badge" /></a>

The 44 police forces that publish crime data on police.uk: 39 in England, four in Wales and the Police Service of Northern Ireland. Each force's police.uk identifier and full name, refreshed monthly from the police.uk API.

Use the identifiers with the police.uk crime downloads and API (https://data.police.uk/), which hold the crime data itself. The sections below describe those police.uk file formats; the files are not part of this package.

## Forces Info

See data/forces.csv and a GDocs version:
https://docs.google.com/spreadsheet/ccc?key=0Aon3JiuouxLUdHNQRGFWQzFRS21fWlV1bzhuSjlJSVE#gid=0

### Population Data

Police Force area population numbers from the Home Office:
http://www.homeoffice.gov.uk/publications/science-research-statistics/research-statistics/crime-research/population-estimates/pfa-la-pop-house-nos-xls

## Stats format

<pre>
Date,Period,Area,Type,Count
2012-04-01,Month,Avon and Somerset Constabulary,Burglary,51
</pre>

## Street

<pre>
Month,Reported by,Falls within,Easting,Northing,Location,Crime type,Context
2012-04,Avon and Somerset Constabulary,Avon and Somerset Constabulary,360667,169714,On or near Hengrove Lane,Burglary,
2012-04,Avon and Somerset Constabulary,Avon and Somerset Constabulary,363360,174812,On or near Mayfield Park South,Burglary,
2012-04,Avon and Somerset Constabulary,Avon and Somerset Constabulary,356417,116223,On or near Hillside Terrace,Burglary,
2012-04,Avon and Somerset Constabulary,Avon and Somerset Constabulary,366011,173580,On or near Brompton Close,Burglary,
2012-04,Avon and Somerset Constabulary,Avon and Somerset Constabulary,360070,169484,On or near Parsons Paddock,Burglary,
2012-04,Avon and Somerset Constabulary,Avon and Somerset Constabulary,372396,164022,On or near East Way,Burglary,
2012-04,Avon and Somerset Constabulary,Avon and Somerset Constabulary,323046,124501,On or near Nightclub,Burglary,
2012-04,Avon and Somerset Constabulary,Avon and Somerset Constabulary,360099,171539,On or near Firfield Street,Burglary,
2012-04,Avon and Somerset Constabulary,Avon and Somerset Constabulary,374604,164984,On or near Charlotte Street,Burglary,
</pre>

## Neighbourhood

Month,Force,Neighbourhood,All crime and ASB,Burglary,Anti-social behaviour,Robbery,Vehicle crime,Violent crime,Public disorder and weapons,Shoplifting,Criminal damage and arson,Other theft,Drugs,Other crime
2012-04,Avon and Somerset Constabulary,JN310,1,1,0,0,0,0,0,0,0,0,0,0
2012-04,Avon and Somerset Constabulary,FW004,11,1,1,0,1,2,0,1,2,1,2,0
2012-04,Avon and Somerset Constabulary,JC205,8,0,7,0,0,0,0,1,0,0,0,0
2012-04,Avon and Somerset Constabulary,JW110,9,2,4,0,0,0,0,0,2,1,0,0
2012-04,Avon and Somerset Constabulary,JW112,2,0,1,0,0,0,0,0,0,1,0,0
2012-04,Avon and Somerset Constabulary,JW109,13,0,5,0,2,0,0,0,1,3,2,0
2012-04,Avon and Somerset Constabulary,JW108,51,4,17,0,1,3,0,5,10,7,2,2
2012-04,Avon and Somerset Constabulary,JW107,39,2,23,0,1,8,0,0,3,1,0,1
2012-04,Avon and Somerset Constabulary,JW106,41,5,13,0,1,6,0,2,7,3,1,3

## Outcomes

<pre>
Month,Reported by,Falls within,Easting,Northing,Location,Outcome type
2012-08,Avon and Somerset Constabulary,Avon and Somerset Constabulary,,,No location,Suspect charged
2012-08,Avon and Somerset Constabulary,Avon and Somerset Constabulary,,,No location,Local resolution
2012-08,Avon and Somerset Constabulary,Avon and Somerset Constabulary,,,No location,Offender sentenced as part of another case
2012-08,Avon and Somerset Constabulary,Avon and Somerset Constabulary,,,No location,Offender given a caution
2012-08,Avon and Somerset Constabulary,Avon and Somerset Constabulary,358631,172503,On or near Prince Street,Suspect charged
2012-08,Avon and Somerset Constabulary,Avon and Somerset Constabulary,362083,182740,On or near Honeysuckle Close,Local resolution
2012-08,Avon and Somerset Constabulary,Avon and Somerset Constabulary,,,No location,Suspect charged
2012-08,Avon and Somerset Constabulary,Avon and Somerset Constabulary,,,No location,Offender given a caution
2012-08,Avon and Somerset Constabulary,Avon and Somerset Constabulary,375327,164974,On or near Johnstone Street,Offender given a caution
</pre>
