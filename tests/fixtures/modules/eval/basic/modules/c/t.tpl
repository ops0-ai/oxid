%{ for i, x in items ~}
${i}=${x}
%{ endfor ~}
%{ if name == "x" }named ${name}%{ else }other%{ endif }