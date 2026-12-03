# Contract oracle: use the installed, exported dsImaging helper, never a copy.
args <- commandArgs(trailingOnly = TRUE)
if (!requireNamespace("dsImaging", quietly = TRUE) ||
    packageVersion("dsImaging") < "0.7.0" ||
    !"imaging_collection_resource" %in% getNamespaceExports("dsImaging")) quit(status = 77L)
settings <- jsonlite::fromJSON(args[[1L]], simplifyVector = FALSE)
resource <- dsImaging::imaging_collection_resource(settings)
cat(jsonlite::toJSON(list(name = resource$name, url = resource$url,
                        identity = resource$identity, secret = resource$secret),
                    auto_unbox = TRUE, null = "null"))
