//! The dependencies of a Rust-code migration's crate, as its crate
//! capture has them.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// The source of a package from crates.io, as cargo writes it.
const CRATES_IO_SOURCE: &str = "registry+https://github.com/rust-lang/crates.io-index";

/// What the source of a package from a git repository starts with, as
/// cargo writes it.
const GIT_SOURCE_PREFIX: &str = "git+";

/// The crates of the migrations engine a Rust-code migration is built
/// with: the only path dependencies a migration can have.
const ENGINE_CRATES: [&str; 7] = [
    "waymark-blanket-impl-macros",
    "waymark-migrations-engine-migration",
    "waymark-migrations-rust-code",
    "waymark-migrations-rust-code-core",
    "waymark-migrations-rust-code-macros",
    "waymark-migrations-source-checksums-core",
    "waymark-migrations-source-checksums-proc-macro-helpers",
];

/// Why a package cannot be a captured dependency: nothing pins its
/// content.
#[derive(Debug, thiserror::Error)]
pub enum CapturedDependencyError {
    /// The package is a path dependency, and not a crate of the
    /// migrations engine.
    #[error("a path dependency outside the migrations engine")]
    PathDependency,

    /// The package is from a git repository, and its source does not say
    /// at which commit.
    #[error("a git dependency without its commit: {source_text}")]
    GitWithoutCommit {
        /// The package's source, as cargo writes it.
        source_text: String,
    },

    /// The package is from neither crates.io nor a git repository.
    #[error("a dependency from neither crates.io nor a git repository: {source_text}")]
    OtherSource {
        /// The package's source, as cargo writes it.
        source_text: String,
    },
}

/// A package a migration depends on, as its crate capture has it: the
/// package together with what pins its content.
///
/// It shows as its line among the capture's dependencies.
#[derive(Debug)]
enum CapturedDependency {
    /// A package from crates.io: a version there never changes content.
    /// Its line is `rmpv 1.3.1`.
    CratesIo {
        /// The package's name.
        name: String,

        /// The package's version.
        version: String,
    },

    /// A package from a git repository. Its line is
    /// `sqlx 0.9.0 (git+https://…#<commit>)`.
    Git {
        /// The package's name.
        name: String,

        /// The package's version.
        version: String,

        /// The package's source, as cargo writes it: it has the commit.
        source: String,
    },

    /// A crate of the migrations engine: its content is not pinned. Its
    /// line is `waymark-migrations-rust-code (path)`.
    EngineCrate {
        /// The crate's name.
        name: String,
    },
}

impl std::fmt::Display for CapturedDependency {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CratesIo { name, version } => write!(formatter, "{name} {version}"),
            Self::Git {
                name,
                version,
                source,
            } => write!(formatter, "{name} {version} ({source})"),
            Self::EngineCrate { name } => write!(formatter, "{name} (path)"),
        }
    }
}

impl CapturedDependency {
    /// The captured dependency of the package `name` at `version` from
    /// `source`, which is `None` for a path dependency.
    fn of(
        name: &str,
        version: &str,
        source: Option<&str>,
    ) -> Result<Self, CapturedDependencyError> {
        let Some(source) = source else {
            if ENGINE_CRATES.contains(&name) {
                return Ok(Self::EngineCrate {
                    name: name.to_owned(),
                });
            }

            return Err(CapturedDependencyError::PathDependency);
        };

        if source == CRATES_IO_SOURCE {
            return Ok(Self::CratesIo {
                name: name.to_owned(),
                version: version.to_owned(),
            });
        }

        if !source.starts_with(GIT_SOURCE_PREFIX) {
            return Err(CapturedDependencyError::OtherSource {
                source_text: source.to_owned(),
            });
        }

        let commit = source
            .rsplit_once('#')
            .map(|(_repository, commit)| commit)
            .unwrap_or_default();

        if commit.is_empty() {
            return Err(CapturedDependencyError::GitWithoutCommit {
                source_text: source.to_owned(),
            });
        }

        Ok(Self::Git {
            name: name.to_owned(),
            version: version.to_owned(),
            source: source.to_owned(),
        })
    }
}

/// The edges of a build's dependency graph that a crate capture follows,
/// each from a package to the packages it depends on.
#[derive(Debug)]
struct NormalEdges<Id> {
    /// Between two packages built for the target platform.
    target: BTreeMap<Id, Vec<Id>>,

    /// From a package built for the target to a proc macro, which is built
    /// for the host.
    proc_macros: BTreeMap<Id, Vec<Id>>,

    /// Between two packages built for the host, normal dependencies alone.
    host: BTreeMap<Id, Vec<Id>>,
}

impl<Id> NormalEdges<Id>
where
    Id: Ord + Copy,
{
    /// The packages `root`, built for the target, depends on through the
    /// edges, directly or through others, each with whether it is reached
    /// for the host. `root` is not among them, unless it depends on itself
    /// through others.
    ///
    /// A package is reached for the target or for the host, or both, and a
    /// package's edges are the ones of the platform it is reached for: a
    /// package that a build dependency alone brings to the host does not
    /// bring its host dependencies in.
    fn reached_from(&self, root: Id) -> BTreeSet<(Id, bool)> {
        let mut reached = BTreeSet::new();
        let mut visited = BTreeSet::new();
        // Each package with whether it is reached for the host.
        let mut to_visit = vec![(root, false)];

        while let Some((id, for_the_host)) = to_visit.pop() {
            if !visited.insert((id, for_the_host)) {
                continue;
            }

            if id != root {
                reached.insert((id, for_the_host));
            }

            let to = |edges: &BTreeMap<Id, Vec<Id>>| edges.get(&id).cloned().unwrap_or_default();

            if for_the_host {
                to_visit.extend(to(&self.host).into_iter().map(|id| (id, true)));
            } else {
                to_visit.extend(to(&self.target).into_iter().map(|id| (id, false)));
                to_visit.extend(to(&self.proc_macros).into_iter().map(|id| (id, true)));
            }
        }

        reached
    }
}

/// A package that cannot be a captured dependency.
#[derive(Debug)]
pub struct RefusedPackage {
    /// The package's name.
    pub name: String,

    /// The package's version.
    pub version: String,

    /// Why it cannot be one.
    pub error: CapturedDependencyError,
}

/// The lines of `packages`, one package to a line.
fn refused_lines(packages: &[RefusedPackage]) -> String {
    let mut lines = String::new();

    for package in packages {
        lines.push_str(&format!(
            "\n    {} {}: {}",
            package.name, package.version, package.error
        ));
    }

    lines
}

/// Error returned by [`of_package`].
#[derive(Debug, thiserror::Error)]
pub enum OfPackageError {
    /// Cargo did not give the dependency graph of the package.
    #[error("running cargo for the dependencies of the package: {0}")]
    Metadata(#[source] guppy::Error),

    /// The dependency graph has no package with the manifest.
    #[error("the dependency graph has no package with the manifest {}", .manifest_path.display())]
    PackageNotFound {
        /// The manifest.
        manifest_path: std::path::PathBuf,
    },

    /// The build of the package could not be resolved from the graph.
    #[error("resolving the build of the package: {0}")]
    Resolve(#[source] guppy::Error),

    /// The migration depends on packages that cannot be captured
    /// dependencies.
    #[error("the migration cannot depend on:{}", refused_lines(.0))]
    Refused(Vec<RefusedPackage>),
}

/// The packages the crate whose manifest is in `manifest_dir` depends on,
/// directly or through others, each as its line among a crate capture's
/// dependencies: the package together with what pins its content.
///
/// They are what the workspace's build, `cargo build` at its root, compiles
/// of the crate through normal dependencies, on every platform: every
/// member of the workspace with its default features, the features cargo
/// turns on in a package being the ones all of them ask for; neither
/// development dependencies nor anyone's build dependencies. The proc
/// macros the crate uses are among them, with their normal dependencies.
///
/// A package from crates.io is `rmpv 1.3.1 [std]`, one from a git
/// repository is `sqlx 0.9.0 (git+https://…#<commit>) [json, postgres]`,
/// and a crate of the migrations engine is
/// `waymark-migrations-rust-code (path) []`: the features in brackets are
/// the ones the build turns on in the package, sorted, an optional
/// dependency's as `dep:<name>`. A package built for the target and for
/// the host with other features has a line for each. Any other package is
/// refused: nothing pins its content.
///
/// The features are the ones of the workspace's build, so a change of the
/// features any member turns on in a package the crate depends on changes
/// the lines; a build of one package alone, `cargo build -p`, can turn on
/// fewer.
///
/// The build is resolved by `guppy`, out of `cargo metadata` run with
/// `--frozen`: cargo changes no lock file and uses no network, so a
/// package of any platform that is not downloaded yet is an error.
pub fn of_package(manifest_dir: &Path) -> Result<BTreeSet<String>, OfPackageError> {
    let manifest_path = manifest_dir.join("Cargo.toml");

    let mut command = guppy::MetadataCommand::new();
    command
        .manifest_path(&manifest_path)
        .other_options(vec!["--frozen".to_owned()]);
    let graph = command.build_graph().map_err(OfPackageError::Metadata)?;

    let Some(root) = graph
        .packages()
        .find(|package| package.manifest_path().as_std_path() == manifest_path)
    else {
        return Err(OfPackageError::PackageNotFound { manifest_path });
    };

    // The workspace's build: every member with its default features,
    // cargo's resolver 3, every platform, no development dependencies.
    let initials = graph
        .resolve_workspace()
        .to_feature_set(guppy::graph::feature::StandardFeatures::Default);
    let features_only = graph
        .resolve_none()
        .to_feature_set(guppy::graph::feature::StandardFeatures::None);
    let build = guppy::graph::cargo::CargoSet::new(
        initials,
        features_only,
        &guppy::graph::cargo::CargoOptions::new(),
    )
    .map_err(OfPackageError::Resolve)?;

    let mut edges = NormalEdges {
        target: BTreeMap::new(),
        proc_macros: BTreeMap::new(),
        host: BTreeMap::new(),
    };
    for link in build.target_links() {
        edges
            .target
            .entry(link.from().id())
            .or_insert_with(Vec::new)
            .push(link.to().id());
    }
    for link in build.proc_macro_links() {
        edges
            .proc_macros
            .entry(link.from().id())
            .or_insert_with(Vec::new)
            .push(link.to().id());
    }
    // A link between two host packages can be a build dependency alone:
    // the dependencies of a proc macro's build script. Its normal side
    // counts when the build turns it on: it is required, or it is optional
    // and the package's feature of it is on.
    for link in build.host_links() {
        if !normal_side_is_on(&link, build.host_features()).map_err(OfPackageError::Resolve)? {
            continue;
        }

        edges
            .host
            .entry(link.from().id())
            .or_insert_with(Vec::new)
            .push(link.to().id());
    }

    let mut lines = BTreeSet::new();
    let mut refused = Vec::new();

    for (id, for_the_host) in edges.reached_from(root.id()) {
        let package = graph.metadata(id).map_err(OfPackageError::Resolve)?;
        let features = if for_the_host {
            build.host_features()
        } else {
            build.target_features()
        };
        let features = features
            .features_for(id)
            .map_err(OfPackageError::Resolve)?
            .map(|features| feature_names(&features))
            .unwrap_or_default();

        let name = package.name();
        let version = package.version().to_string();
        let source = match package.source() {
            guppy::graph::PackageSource::Workspace(_) | guppy::graph::PackageSource::Path(_) => {
                None
            }
            guppy::graph::PackageSource::External(source) => Some(source),
        };

        match CapturedDependency::of(name, &version, source) {
            Ok(captured) => {
                lines.insert(format!("{captured} [{}]", features.join(", ")));
            }
            Err(error) => refused.push(RefusedPackage {
                name: name.to_owned(),
                version,
                error,
            }),
        }
    }

    if !refused.is_empty() {
        return Err(OfPackageError::Refused(refused));
    }

    Ok(lines)
}

/// Whether the build with the host features `host_features` turns on the
/// normal side of `link`, a link between two host packages: on some
/// platform, it is required, or it is optional and the feature of it is
/// on in the package it is from.
fn normal_side_is_on(
    link: &guppy::graph::PackageLink<'_>,
    host_features: &guppy::graph::feature::FeatureSet<'_>,
) -> Result<bool, guppy::Error> {
    let normal = link.normal();

    if !normal.status().required_status().is_never() {
        return Ok(true);
    }

    if normal.status().optional_status().is_never() {
        return Ok(false);
    }

    host_features.contains((
        link.from().id(),
        guppy::graph::feature::FeatureLabel::OptionalDependency(link.dep_name()),
    ))
}

/// The names of `features`, sorted: a feature of the package's
/// `[features]` table as it is, and an optional dependency's as
/// `dep:<name>`.
fn feature_names(features: &guppy::graph::feature::FeatureList<'_>) -> Vec<String> {
    let mut names: Vec<String> = features
        .labels()
        .iter()
        .filter_map(|label| match label {
            guppy::graph::feature::FeatureLabel::Base => None,
            guppy::graph::feature::FeatureLabel::Named(name) => Some((*name).to_owned()),
            guppy::graph::feature::FeatureLabel::OptionalDependency(name) => {
                Some(format!("dep:{name}"))
            }
        })
        .collect();

    names.sort();

    names
}

#[cfg(test)]
mod tests;
