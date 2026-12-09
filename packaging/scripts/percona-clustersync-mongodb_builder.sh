#!/bin/sh

shell_quote_string() {
    echo "$1" | sed -e 's,\([^a-zA-Z0-9/_.=-]\),\\\1,g'
}

usage() {
    cat <<EOF
Usage: $0 [OPTIONS]
    The following options may be given :
        --builddir=DIR      Absolute path to the dir where all actions will be performed
        --get_sources       Source will be downloaded from github
        --build_src_rpm     If it is set - src rpm will be built
        --build_src_deb  If it is set - source deb package will be built
        --build_rpm         If it is set - rpm will be built
        --build_deb         If it is set - deb will be built
        --build_tarball     If it is set - tarball will be built
        --install_deps      Install build dependencies(root privileges are required)
        --branch            Branch for build
        --repo              Repo for build
        --version           Version to build

        --help) usage ;;
Example $0 --builddir=/tmp/percona-clustersync-mongodb --get_sources=1 --build_src_rpm=1 --build_rpm=1
EOF
    exit 1
}

append_arg_to_args() {
    args="$args "$(shell_quote_string "$1")
}

parse_arguments() {
    pick_args=
    if test "$1" = PICK-ARGS-FROM-ARGV; then
        pick_args=1
        shift
    fi

    for arg; do
        val=$(echo "$arg" | sed -e 's;^--[^=]*=;;')
        case "$arg" in
        --builddir=*) WORKDIR="$val" ;;
        --build_src_rpm=*) SRPM="$val" ;;
        --build_src_deb=*) SDEB="$val" ;;
        --build_rpm=*) RPM="$val" ;;
        --build_deb=*) DEB="$val" ;;
        --build_tarball=*) TARBALL="$val" ;;
        --get_sources=*) SOURCE="$val" ;;
        --branch=*) BRANCH="$val" ;;
        --repo=*) REPO="$val" ;;
        --version=*) VERSION="$val" ;;
        --install_deps=*) INSTALL="$val" ;;
        --release=*) RELEASE="$val" ;;
        --help) usage ;;
        *)
            if test -n "$pick_args"; then
                append_arg_to_args "$arg"
            fi
            ;;
        esac
    done
}

check_workdir() {
    if [ "x$WORKDIR" = "x$CURDIR" ]; then
        echo >&2 "Current directory cannot be used for building!"
        exit 1
    else
        if ! test -d "$WORKDIR"; then
            echo >&2 "$WORKDIR is not a directory."
            exit 1
        fi
    fi
    return
}

get_sources() {
    cd "${WORKDIR}"
    if [ "${SOURCE}" = 0 ]; then
        echo "Sources will not be downloaded"
        return 0
    fi
    PRODUCT=percona-clustersync-mongodb
    PRODUCT_FULL=${PRODUCT}-${VERSION}
    echo "PRODUCT=${PRODUCT}" >percona-clustersync-mongodb.properties
    echo "BUILD_NUMBER=${BUILD_NUMBER}" >>percona-clustersync-mongodb.properties
    echo "BUILD_ID=${BUILD_ID}" >>percona-clustersync-mongodb.properties
    echo "VERSION=${VERSION}" >>percona-clustersync-mongodb.properties
    echo "BRANCH=${BRANCH}" >>percona-clustersync-mongodb.properties
    git clone "$REPO" ${PRODUCT}

    retval=$?
    if [ $retval != 0 ]; then
        echo "There were some issues during repo cloning from github. Please retry one more time"
        exit 1
    fi
    cd percona-clustersync-mongodb
    if [ ! -z "$BRANCH" ]; then
        git reset --hard
        git clean -xdf
        git checkout "$BRANCH"
    fi
    REVISION=$(git rev-parse --short HEAD)
    GITCOMMIT=$(git rev-parse HEAD 2>/dev/null)
    GITBRANCH=$(git rev-parse --abbrev-ref HEAD 2>/dev/null)
    COMPONENT_VERSION=$(git describe --abbrev=0 --always --tags)
    echo "VERSION=${VERSION}" >VERSION
    echo "REVISION=${REVISION}" >>VERSION
    echo "GITCOMMIT=${GITCOMMIT}" >>VERSION
    echo "GITBRANCH=${GITBRANCH}" >>VERSION
    echo "COMPONENT_VERSION=${COMPONENT_VERSION}" >>VERSION
    echo "REVISION=${REVISION}" >>${WORKDIR}/percona-clustersync-mongodb.properties
    rm -fr debian rpm
    echo "percona-clustersync-mongodb (${VERSION}) unstable; urgency=low" >> packaging/debian/changelog
    echo "  * Initial Release." >> packaging/debian/changelog
    echo " -- SurabhiBhat <surabhi.bhat@percona.com> $(date -R)" >> packaging/debian/changelog
    cd ${WORKDIR}
    mv percona-clustersync-mongodb ${PRODUCT}-${VERSION}
    tar --owner=0 --group=0 --exclude=.* -czf ${PRODUCT}-${VERSION}.tar.gz ${PRODUCT}-${VERSION}
    echo "UPLOAD=UPLOAD/experimental/BUILDS/${PRODUCT}/${PRODUCT}-${VERSION}/${BRANCH}/${REVISION}/${BUILD_ID}" >>percona-clustersync-mongodb.properties
    mkdir $WORKDIR/source_tarball
    mkdir $CURDIR/source_tarball
    cp ${PRODUCT}-${VERSION}.tar.gz $WORKDIR/source_tarball
    cp ${PRODUCT}-${VERSION}.tar.gz $CURDIR/source_tarball
    cd $CURDIR
    rm -rf percona-clustersync-mongodb
    return
}

get_system() {
    if [ -f /etc/redhat-release ]; then
        export RHEL=$(rpm --eval %rhel)
        export OS_NAME="el$RHEL"
        export OS="rpm"
        export ARCH=$(echo $(uname -m) | sed -e 's:i686:i386:g')
    elif [ -f /etc/amazon-linux-release ]; then
        export RHEL=$(rpm --eval %amzn)
        export OS_NAME="amzn$RHEL"
        export OS="rpm"
        export ARCH=$(echo $(uname -m) | sed -e 's:i686:i386:g')
    else
        ARCH=$(uname -m)
        OS_NAME="$(lsb_release -sc)"
        OS="deb"
    fi
    return
}

install_golang() {
    if [ x"$ARCH" = "xx86_64" ]; then
        GO_ARCH="amd64"
    elif [ x"$ARCH" = "xaarch64" ]; then
        GO_ARCH="arm64"
    fi
    GO_VERSION="1.27.3"
    GO_TAR="go${GO_VERSION}.linux-${GO_ARCH}.tar.gz"
    GO_URL="https://go.dev/dl/${GO_TAR}"
    DL_PATH="/tmp/${GO_TAR}"
    for i in {1..3}; do
        wget -q "$GO_URL" -O "$DL_PATH" && break
        echo "Failed to download GOLang, retrying in 10 seconds..."
        sleep 10
    done
    tar --transform=s,go,go${GO_VERSION}, -zxf "$DL_PATH"
    rm -rf /usr/local/go*
    mv go${GO_VERSION} /usr/local/
    ln -s /usr/local/go${GO_VERSION} /usr/local/go
}

tool_version() {
    "$1" version 2>/dev/null | awk '$1 == "Version:" { print $2; exit }'
}

install_sbom_tools() {
    # Install Syft (SBOM generator) and Grype (vulnerability scanner) on the
    # build host.
    #
    # Use the official Anchore installer scripts because they auto-detect the
    # host architecture (x86_64 -> amd64, aarch64 -> arm64) and OS.
    for tool in syft grype; do
        case "$tool" in
            syft) version="1.51.1" ;;
            grype) version="0.118.0" ;;
        esac
        url="https://raw.githubusercontent.com/anchore/${tool}/main/install.sh"
        installed_version=$(tool_version "$tool")
        if [ "$installed_version" != "$version" ]; then
            for i in 1 2 3; do
                curl -fsSL "$url" | sh -s -- -b /usr/local/bin "v${version}"
                installed_version=$(tool_version "$tool")
                [ "$installed_version" = "$version" ] && break
                sleep 10
            done
        fi
        installed_version=$(tool_version "$tool")
        if [ "$installed_version" != "$version" ]; then
            echo "ERROR: expected ${tool} ${version}, found ${installed_version:-missing}" >&2
            exit 1
        fi
    done
    syft version
    grype version
}

install_deps() {
    if [ $INSTALL = 0 ]; then
        echo "Dependencies will not be installed"
        return
    fi
    if [ ! $(id -u) -eq 0 ]; then
        echo "It is not possible to install dependencies. Please run as root"
        exit 1
    fi
    CURPLACE=$(pwd)

    if [ "x$OS" = "xrpm" ]; then
        yum clean all
        if [ "x${RHEL}" != "x2023" ]; then
            yum -y install epel-release
        fi
        yum -y install git wget jq
        yum -y install rpm-build make rpmdevtools golang systemd
        install_golang
    else
        until apt-get update; do
            sleep 1
            echo "waiting"
        done
        DEBIAN_FRONTEND=noninteractive apt-get -y install lsb-release
        export DEBIAN=$(lsb_release -sc)
        export ARCH=$(echo $(uname -m) | sed -e 's:i686:i386:g')
        INSTALL_LIST="wget devscripts debhelper debconf pkg-config curl make golang git systemd jq"
        until DEBIAN_FRONTEND=noninteractive apt-get -y install ${INSTALL_LIST}; do
            sleep 1
            echo "waiting"
        done
        install_golang
    fi
    install_sbom_tools
    return
}

get_tar() {
    # `local` keeps TARBALL from clobbering the global flag that controls
    # whether build_tarball runs at the end of the main flow.
    local TARBALL=$1
    TARFILE=$(basename $(find $WORKDIR/$TARBALL -name 'percona-clustersync-mongodb*.tar.gz' | sort | tail -n1))
    if [ -z $TARFILE ]; then
        TARFILE=$(basename $(find $CURDIR/$TARBALL -name 'percona-clustersync-mongodb*.tar.gz' | sort | tail -n1))
        if [ -z $TARFILE ]; then
            echo "There is no $TARBALL for build"
            exit 1
        else
            cp $CURDIR/$TARBALL/$TARFILE $WORKDIR/$TARFILE
        fi
    else
        cp $WORKDIR/$TARBALL/$TARFILE $WORKDIR/$TARFILE
    fi
    return
}

get_deb_sources() {
    local param=$1
    echo $param
    local FILE=$(basename $(find $WORKDIR/source_deb -name "percona-clustersync-mongodb*.$param" | sort | tail -n1))
    if [ -z $FILE ]; then
        FILE=$(basename $(find $CURDIR/source_deb -name "percona-clustersync-mongodb*.$param" | sort | tail -n1))
        if [ -z $FILE ]; then
            echo "There is no sources for build"
            exit 1
        else
            cp $CURDIR/source_deb/$FILE $WORKDIR/
        fi
    else
        cp $WORKDIR/source_deb/$FILE $WORKDIR/
    fi
    return
}

build_srpm() {
    if [ $SRPM = 0 ]; then
        echo "SRC RPM will not be created"
        return
    fi
    if [ "x$OS" = "xdeb" ]; then
        echo "It is not possible to build src rpm here"
        exit 1
    fi
    cd $WORKDIR
    get_tar "source_tarball"
    rm -fr rpmbuild
    ls | grep -v tar.gz | xargs rm -rf
    TARFILE=$(find . -name 'percona-clustersync-mongodb*.tar.gz' | sort | tail -n1)
    SRC_DIR=${TARFILE%.tar.gz}
    mkdir -vp rpmbuild/{SOURCES,SPECS,BUILD,SRPMS,RPMS}
    tar vxzf ${WORKDIR}/${TARFILE} --wildcards '*/packaging' --strip=1
    tar vxzf ${WORKDIR}/${TARFILE} --wildcards '*/VERSION' --strip=1
    source VERSION
    #
    sed -e "s:@@VERSION@@:${VERSION}:g" \
        -e "s:@@RELEASE@@:${RELEASE}:g" \
        -e "s:@@REVISION@@:${REVISION}:g" \
        packaging/rpm/percona-clustersync-mongodb.spec >rpmbuild/SPECS/percona-clustersync-mongodb.spec
    mv -fv ${TARFILE} ${WORKDIR}/rpmbuild/SOURCES
    rpmbuild -bs --define "_topdir ${WORKDIR}/rpmbuild" --define "version ${VERSION}" --define "dist .generic" rpmbuild/SPECS/percona-clustersync-mongodb.spec
    mkdir -p ${WORKDIR}/srpm
    mkdir -p ${CURDIR}/srpm
    cp rpmbuild/SRPMS/*.src.rpm ${CURDIR}/srpm
    cp rpmbuild/SRPMS/*.src.rpm ${WORKDIR}/srpm
    return
}

build_rpm() {
    if [ $RPM = 0 ]; then
        echo "RPM will not be created"
        return
    fi
    if [ "x$OS" = "xdeb" ]; then
        echo "It is not possible to build rpm here"
        exit 1
    fi
    SRC_RPM=$(basename $(find $WORKDIR/srpm -name 'percona-clustersync-mongodb*.src.rpm' | sort | tail -n1))
    if [ -z $SRC_RPM ]; then
        SRC_RPM=$(basename $(find $CURDIR/srpm -name 'percona-clustersync-mongodb*.src.rpm' | sort | tail -n1))
        if [ -z $SRC_RPM ]; then
            echo "There is no src rpm for build"
            echo "You can create it using key --build_src_rpm=1"
            exit 1
        else
            cp $CURDIR/srpm/$SRC_RPM $WORKDIR
        fi
    else
        cp $WORKDIR/srpm/$SRC_RPM $WORKDIR
    fi
    cd $WORKDIR
    rm -fr rpmbuild
    mkdir -vp rpmbuild/{SOURCES,SPECS,BUILD,SRPMS,RPMS}
    cp $SRC_RPM rpmbuild/SRPMS/

    ARCH=$(echo $(uname -m) | sed -e 's:i686:i386:g')

    echo "RHEL=${RHEL}" >>percona-clustersync-mongodb.properties
    echo "ARCH=${ARCH}" >>percona-clustersync-mongodb.properties
    [[ ${PATH} == *"/usr/local/go/bin"* && -x /usr/local/go/bin/go ]] || export PATH=/usr/local/go/bin:${PATH}
    export GOROOT="/usr/local/go/"
    export GOPATH=$(pwd)/
    export PATH="/usr/local/go/bin:$PATH:$GOPATH"
    export GOBINPATH="/usr/local/go/bin"
    export GO111MODULE=on
    export GOMODCACHE=${WORKDIR}/go-mod-cache
    #fi
    rpmbuild --define "_topdir ${WORKDIR}/rpmbuild" --define "dist .$OS_NAME" --rebuild rpmbuild/SRPMS/$SRC_RPM

    return_code=$?
    if [ $return_code != 0 ]; then
        exit $return_code
    fi
    mkdir -p ${WORKDIR}/rpm
    mkdir -p ${CURDIR}/rpm
    cp rpmbuild/RPMS/*/*.rpm ${WORKDIR}/rpm
    cp rpmbuild/RPMS/*/*.rpm ${CURDIR}/rpm
}

build_source_deb() {
    if [ $SDEB = 0 ]; then
        echo "source deb package will not be created"
        return
    fi
    if [ "x$OS" = "xrmp" ]; then
        echo "It is not possible to build source deb here"
        exit 1
    fi
    rm -rf percona-clustersync-mongodb*
    get_tar "source_tarball"
    rm -f *.dsc *.orig.tar.gz *.changes *.tar.xz
    #
    TARFILE=$(basename $(find . -name 'percona-clustersync-mongodb*.tar.gz' | sort | tail -n1))
    DEBIAN=$(lsb_release -sc)
    ARCH=$(echo $(uname -m) | sed -e 's:i686:i386:g')
    tar zxf ${TARFILE}
    BUILDDIR=${TARFILE%.tar.gz}
    #
    rm -fr ${BUILDDIR}/debian
    cp -av ${BUILDDIR}/packaging/debian ${BUILDDIR}
    #
    mv ${TARFILE} ${PRODUCT}_${VERSION}.orig.tar.gz
    cd ${BUILDDIR}
    source VERSION
    cp -r packaging/debian ./
    sed -i "s:@@VERSION@@:${VERSION}:g" debian/rules
    sed -i "s:@@REVISION@@:${REVISION}:g" debian/rules
    sed -i "s:sysconfig:default:" packaging/conf/pcsm.service
    dch -D unstable --force-distribution -v "${VERSION}" "Update to new percona-clustersync-mongodb version ${VERSION}"
    dpkg-buildpackage -S
    cd ../
    mkdir -p $WORKDIR/source_deb
    mkdir -p $CURDIR/source_deb
    #cp *_source.changes $WORKDIR/source_deb
    cp *.dsc $WORKDIR/source_deb
    cp *.tar.xz $WORKDIR/source_deb
   # cp *.orig.tar.gz $WORKDIR/source_deb
   # cp *.diff.gz $WORKDIR/source_deb
   # cp *_source.changes $CURDIR/source_deb
    cp *.dsc $CURDIR/source_deb
    cp *.tar.xz $CURDIR/source_deb
   # cp *.orig.tar.gz $CURDIR/source_deb
   # cp *.diff.gz $CURDIR/source_deb
}

build_deb() {
    if [ $DEB = 0 ]; then
        echo "Binary deb package will not be created"
        return
    fi
    if [ "x$OS" = "xrmp" ]; then
        echo "It is not possible to build binary deb here"
        exit 1
    fi
    for file in 'dsc' 'tar.xz'; do
        get_deb_sources $file
    done
    cd $WORKDIR
    rm -fv *.deb
    #
    export DEBIAN=$(lsb_release -sc)
    export ARCH=$(echo $(uname -m) | sed -e 's:i686:i386:g')
    #
    echo "DEBIAN=${DEBIAN}" >>percona-clustersync-mongodb.properties
    echo "ARCH=${ARCH}" >>percona-clustersync-mongodb.properties

    #
    DSC=$(basename $(find . -name '*.dsc' | sort | tail -n1))
    #
    dpkg-source -x ${DSC}
    #
    cd ${PRODUCT}-${VERSION}
    source VERSION

    dch -m -D "${DEBIAN}" --force-distribution -v "${VERSION}-${RELEASE}.${DEBIAN}" 'Update distribution'

    export PATH=/usr/local/go/bin:${PATH}
    export GOROOT="/usr/local/go/"
    export GOPATH=$(pwd)/build
    export PATH="/usr/local/go/bin:$PATH:$GOPATH"
    export GO_BUILD_LDFLAGS="-w -s -X main.version=${VERSION} -X main.commit=${REVISION}"
    export GOBINPATH="/usr/local/go/bin"
    export GO111MODULE=on
    export GOMODCACHE=${WORKDIR}/go-mod-cache
    dpkg-buildpackage -rfakeroot -us -uc -b
    mkdir -p $CURDIR/deb
    mkdir -p $WORKDIR/deb
    cp $WORKDIR/*.deb $WORKDIR/deb
    cp $WORKDIR/*.deb $CURDIR/deb
}

build_tarball() {
    if [ $TARBALL = 0 ]; then
        echo "Binary tarball will not be created"
        return
    fi
    get_tar "source_tarball"
    cd $WORKDIR
    TARFILE=$(basename $(find . -name 'percona-clustersync-mongodb*.tar.gz' | sort | tail -n1))

    if [ -f /etc/debian_version ]; then
        export DEBIAN_VERSION="$(lsb_release -sc)"
        export DEBIAN="$(lsb_release -sc)"
    fi
    #
    if [ -f /etc/redhat-release ]; then
        RHEL=$(rpm --eval %rhel)
    fi
    #
    ARCH=$(uname -m 2>/dev/null || true)
    TARFILE=$(basename $(find . -name 'percona-clustersync-mongodb*.tar.gz' | sort | grep -v "tools" | tail -n1))
    PCSMDIR=${TARFILE%.tar.gz}
    PCSMDIR_ABS=${WORKDIR}/${PCSMDIR}

    tar xzf $TARFILE
    rm -f $TARFILE
    mkdir -p build/src/github.com/percona/percona-clustersync-mongodb
    mv ${PCSMDIR}/* build/src/github.com/percona/percona-clustersync-mongodb/
    export PATH=/usr/local/go/bin:${PATH}
    export GOROOT="/usr/local/go/"
    export GOPATH=${PWD}/build
    export PATH="/usr/local/go/bin:${PATH}:${GOPATH}"
    export GOBINPATH="/usr/local/go/bin"

    cd build/src/github.com/percona/percona-clustersync-mongodb/
    source VERSION
    export VERSION
    export GITBRANCH
    export GITCOMMIT
    make build
    cp ./bin/pcsm ${WORKDIR}/${PCSMDIR}/

    # Place SBOM at the root of the tarball staging dir so it will be packed
    # in the archive root.
    # Scope = ./bin only (the pcsm Go binary that goes into the tarball).
    # Catalogers limited to go-module-binary-cataloger because a tarball is
    # OS-agnostic; the "file" cataloger group is disabled to keep package
    # granularity (no per-file hashes/metadata).
    # The jq count below guards against silent syft failures.
    SBOM_FILE="${WORKDIR}/${PCSMDIR}/${PRODUCT}-${VERSION}.cdx.json"
    echo "Generating CycloneDX 1.6 SBOM for binary tarball..."
    syft scan "dir:./bin" \
        --override-default-catalogers go-module-binary-cataloger \
        --select-catalogers "-file" \
        --source-name "percona-clustersync-mongodb" \
        --source-version "${VERSION}" \
        -o "cyclonedx-json@1.6=${SBOM_FILE}" \
        || { echo "ERROR: syft scan failed for binary tarball" >&2; exit 1; }
    # Overwrite syft's auto-generated metadata.component (type=file, opaque
    # bom-ref) with a proper application identity including a PURL. Tarball is
    # OS-agnostic, so PURL type is "generic".
    # Also link the root to the top-level components in dependencies[]:
    # syft doesn't emit that entry and claircore (Red Hat scan) fails without it.
    SBOM_PURL="pkg:generic/percona-clustersync-mongodb@${VERSION}"
    jq --arg purl "${SBOM_PURL}" --arg ver "${VERSION}" '.metadata.component = {
        "bom-ref": $purl,
        "type": "application",
        "name": "percona-clustersync-mongodb",
        "version": $ver,
        "purl": $purl
    }
    | ([.components[]?."bom-ref"]) as $all
    | ([.dependencies[]?.dependsOn[]?] | unique) as $child
    | .dependencies = ((.dependencies // []) + [{"ref": $purl, "dependsOn": ($all - $child)}])' \
        "${SBOM_FILE}" > "${SBOM_FILE}.tmp" && mv "${SBOM_FILE}.tmp" "${SBOM_FILE}"
    COMPONENT_COUNT=$(jq '.components | length' "${SBOM_FILE}")
    if [ "$COMPONENT_COUNT" -lt 10 ]; then
        echo "ERROR: tarball SBOM has only ${COMPONENT_COUNT} components" >&2
        exit 1
    fi
    echo "Tarball SBOM: ${SBOM_FILE} (${COMPONENT_COUNT} components)"

    cd ${WORKDIR}/

    tar --owner=0 --group=0 -czf ${WORKDIR}/${PCSMDIR}-${ARCH}.tar.gz ${PCSMDIR}
    DIRNAME="tarball"
    mkdir -p ${WORKDIR}/${DIRNAME}
    mkdir -p ${CURDIR}/${DIRNAME}
    cp ${WORKDIR}/${PCSMDIR}-${ARCH}.tar.gz ${WORKDIR}/${DIRNAME}
    cp ${WORKDIR}/${PCSMDIR}-${ARCH}.tar.gz ${CURDIR}/${DIRNAME}
}

CURDIR=$(pwd)
VERSION_FILE=$CURDIR/percona-clustersync-mongodb.properties
args=
WORKDIR=
SRPM=0
SDEB=0
RPM=0
DEB=0
SOURCE=0
TARBALL=0
OS_NAME=
ARCH=
OS=
INSTALL=0
VERSION="1.0"
RELEASE="1"
REVISION=0
BRANCH="main"
REPO="https://github.com/percona/percona-clustersync-mongodb.git"
PRODUCT=percona-clustersync-mongodb
parse_arguments PICK-ARGS-FROM-ARGV "$@"

check_workdir
get_system
install_deps
get_sources
build_tarball
build_srpm
build_source_deb
build_rpm
build_deb
