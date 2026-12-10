# Open MCT 4.3.1 and apache-arrow from npm, served by the official Apache image with standard modules only.
FROM node:22-slim AS web
WORKDIR /w
RUN npm pack openmct@4.3.1 apache-arrow@21.2.0 >/dev/null \
 && mkdir openmct arrow && tar xzf openmct-4.3.1.tgz -C openmct && tar xzf apache-arrow-21.2.0.tgz -C arrow

FROM httpd:2.4
COPY httpd.conf /usr/local/apache2/conf/httpd.conf
COPY site/ /usr/local/apache2/htdocs/
COPY --from=web /w/openmct/package/dist /usr/local/apache2/htdocs/openmct/dist
COPY --from=web /w/arrow/package/Arrow.es2015.min.js /usr/local/apache2/htdocs/openmct/vendor/Arrow.es2015.min.js
RUN mkdir -p /var/cache/apache2/tiles && chown -R www-data:www-data /var/cache/apache2
