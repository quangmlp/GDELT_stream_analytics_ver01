"""Source-only derivative of qualified A1; no runtime/dependency rebuild."""
import argparse
import json
import os
from pathlib import Path
import re
from .package import ROOT, export_source, digest, head_revision, require_clean_source, write_json

PROTECTED=('requirements.txt','storage/requirements.txt','storage/runtime-versions.json','storage/jvm/Commit.java')
# Resolved read-only from registry-1.docker.io on 2026-12-07: the OCI index digest equals the
# Docker-Content-Digest header and the SHA-256 of the returned bytes (see the A1 packaging guide).
FRONTEND='docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e'
FRONTEND_PATTERN=r'docker/dockerfile:[0-9.]+@sha256:[a-f0-9]{64}'


def snapshot(output,*,parent=None,root=ROOT):
    """Freeze the new source without requiring a registry or touching A1."""
    require_clean_source(Path(root).resolve(),head_revision(root))  # Refuse before creating output.
    output.mkdir(parents=True,exist_ok=False)
    source=export_source(root,output/'source')
    qualified=json.loads((Path(root)/'deployment/images/a1-qualified-inputs.json').read_text())
    write_json(output/'stage-source.json',{'parent_image':parent,
        'qualified_parent_local_identity':qualified['image'],'source':source})
    return {'context':str(output),'artifact':source['processing_artifact'],
            'source_sha256':digest(output/'stage-source.json'),'state':'SOURCE_FROZEN_IMAGE_BUILD_PENDING'}


def prepare(parent,output,*,root=ROOT):
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._:/-]*@sha256:[a-f0-9]{64}',parent):raise ValueError('Pinned A1 parent image required')
    if not re.fullmatch(FRONTEND_PATTERN,FRONTEND):raise ValueError('Dockerfile frontend must be pinned by digest')
    result=snapshot(output,parent=parent,root=root)
    (output/'Dockerfile').write_text('# syntax='+FRONTEND+'''
FROM '''+parent+'''
USER 0
RUN --network=none python -m deployment.runtime verify
COPY source/ /opt/gdelt/
COPY stage-source.json /opt/a1/stage-source.json
RUN --network=none python -m deployment.stage_image reseal
USER 10001:10001
RUN --network=none PYSPARK_SUBMIT_ARGS="--driver-memory 768m pyspark-shell" SPARK_LOCAL_IP=127.0.0.1 python -m deployment.runtime probe --master 'local[2]' --output /work/stage-a-probe.json
WORKDIR /opt/gdelt
''')
    (output/'.dockerignore').write_text('*\n!source/\n!source/**\n!stage-source.json\n!Dockerfile\n')
    return {**result,'state':'BUILD_CONTEXT_PREPARED_IMAGE_BUILD_PENDING'}


def prepare_local(output,*,root=ROOT):
    """Use the cached locator only with runner-enforced immutable ID/layer checks."""
    qualified=json.loads((Path(root)/'deployment/images/a1-qualified-inputs.json').read_text())['image']
    locator=next(t for t in qualified['tags'] if t.startswith('gdelt-driver:'))
    parent='gdelt-driver@'+qualified['id']
    result=prepare(parent,output,root=root)
    recipe=output/'Dockerfile'
    recipe.write_text(recipe.read_text().replace('FROM '+parent,'FROM '+locator,1))
    metadata=json.loads((output/'stage-source.json').read_text())
    metadata['local_parent_locator']=locator
    metadata['local_parent_expected_id']=qualified['id']
    write_json(output/'stage-source.json',metadata)
    return {**result,'source_sha256':digest(output/'stage-source.json'),'local_parent_locator':locator,
            'local_parent_expected_id':qualified['id'],'requires_id_and_layer_verification':True}


def reseal():
    from . import runtime
    qualified=json.loads((ROOT/'deployment/images/a1-qualified-inputs.json').read_text())
    if digest(runtime.MANIFEST)!=qualified['build_manifest_sha256']:raise ValueError('Parent is not the recorded qualified A1 build')
    parent=json.loads(runtime.MANIFEST.read_text());stage=json.loads(Path('/opt/a1/stage-source.json').read_text())
    if 'parent_image' in parent:raise ValueError('Use the original qualified A1 parent, not a chain of overlays')
    for relative in PROTECTED:
        if stage['source']['files'].get(relative)!=parent['source']['files'].get(relative):raise ValueError('Stage A cannot change runtime pins or JVM bridge: '+relative)
    # Preserve and compare every installed runtime/JAR byte; only application source changes.
    old=json.loads(runtime.RECORD.read_text())
    if runtime.runtime_files()!=old['files']:raise ValueError('Installed runtime/JAR files changed')
    write_json(Path('/opt/a1/parent-build-manifest.json'),parent)
    write_json(Path('/opt/a1/parent-runtime.json'),old)
    parent['parent_image']=stage['parent_image'];parent['source']=stage['source']
    write_json(runtime.MANIFEST,parent)
    current=runtime.inspect_runtime()
    for key in ('python','packages','java','scala','files','java_binary_sha256'):
        if current[key]!=old[key]:raise ValueError('Runtime differs from A1: '+key)
    write_json(runtime.RECORD,current)


def main():
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest='mode',required=True)
    prepare_parser=sub.add_parser('prepare');prepare_parser.add_argument('--parent',required=True);prepare_parser.add_argument('--output',type=Path,required=True)
    sub.add_parser('snapshot').add_argument('--output',type=Path,required=True)
    sub.add_parser('prepare-local').add_argument('--output',type=Path,required=True)
    sub.add_parser('reseal');args=p.parse_args()
    if args.mode=='prepare':print(json.dumps(prepare(args.parent,args.output),sort_keys=True))
    elif args.mode=='snapshot':print(json.dumps(snapshot(args.output),sort_keys=True))
    elif args.mode=='prepare-local':print(json.dumps(prepare_local(args.output),sort_keys=True))
    else:reseal()


if __name__=='__main__':main()
